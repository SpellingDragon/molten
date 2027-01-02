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
    BuiltTurn, ExtractedBlock, MediaBudgets, TurnBuildOptions, body_messages, build_turn, chain_of,
    client_session_of, conversation_scope, digest16, extract_context_blocks,
    extract_trailing_tool_graft_token, extract_trailing_tool_task_notifications,
    extract_workspace_dir, fingerprints, has_real_user_text, legacy_chain_of, opening_of,
    runtime_of, split_runtime, text_fp,
};
use molten_core::planes::{
    ExecutionPlaneSpec, MOLTEN_ACTIVATE_HEADER, MOLTEN_PLANES_HEADER, MOLTEN_PLANES_JSON_HEADER,
    MOLTEN_WORKSPACE_HEADER, PlaneResolveError, PlaneRouteSource, ResolvedPlaneTarget,
    SessionPlaneBindings, extract_inline_activate_directive, is_subagent_orchestration_tool,
    normalize_workspace_path, parse_mcp_tool_namespace, resolve_target_plane,
    split_model_plane_selector,
};
use molten_core::protocol::{
    DownstreamProtocol, ProtocolStreamEncoder, format_error_body, format_non_stream_reply,
    format_non_stream_tool_calls,
};
use molten_core::session::{
    BranchBook, BranchRecord, MOLTEN_SESSION_HEADER, PendingSessionEvent, SessionEventKind,
    SessionSelectorError, SessionTurnCommit, is_valid_attach_session_id,
};
use molten_core::spill::cleanup_spill_files;
use molten_core::store::{
    RequestLogger, StateDb, cleanup_tmp_files, now_ms, rotate_file_if_needed, state_db_path,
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
use molten_mcp::interceptor::{InterceptorChain, VaultSyscallInterceptor};
use molten_mcp::pool::{
    McpPoolManager, ParkedMcpCall, PoolHandle, RuntimeSlot, TurnEnqueueResult, TurnPoolHooks,
};
use molten_mcp::tools::{context_block_tool, control_plane_for, mcp_tools_for};
use rand::Rng;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::control_mcp::{
    LiveSessionRuntimeInfo, SessionActivationOutcome, SessionExecutionPhase,
    SessionRuntimeInspector,
};

const RESUMED_NOTICE_BLOCK_MAX_BYTES: usize = 2048;
const RESUMED_NOTICE_SUMMARY_MAX_BYTES: usize = 240;
const MAX_LEDGER_SUMMARY_CHARS: usize = 240;
const MODEL_MISS_REFRESH_COOLDOWN_MS: i64 = 30_000;
const MOLTEN_BACKEND_SLOT_HEADER: &str = "x-molten-backend-slot";
const MOLTEN_EXECUTION_PLANE_HEADER: &str = "x-molten-execution-plane";
const MOLTEN_CLIENT_SCOPE_HEADER: &str = "x-molten-client-scope";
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

fn rate_limit_model_label(raw: &str) -> String {
    let tail = raw.rsplit('/').next().unwrap_or(raw).trim();
    strip_effort_suffix(tail).0.to_string()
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

fn call_is_subagent(name: &str) -> bool {
    if is_subagent_orchestration_tool(name) {
        return true;
    }
    parse_mcp_tool_namespace(name).is_some_and(|(_, tool)| is_subagent_orchestration_tool(tool))
}

fn turn_has_suspended_subagent(act: &ActiveTurn) -> bool {
    let Ok(inner) = act.inner.lock() else {
        return false;
    };
    inner
        .suspended
        .as_ref()
        .is_some_and(|susp| susp.calls.iter().any(|c| call_is_subagent(&c.name)))
}

fn should_detach_as_subagent(
    act: &ActiveTurn,
    messages: &[Value],
    chain: &[String],
    dialogue_count: usize,
) -> bool {
    if suspended_turn_can_resume(act, messages) {
        return false;
    }
    let Ok(inner) = act.inner.lock() else {
        return false;
    };
    let Some(susp) = inner.suspended.as_ref() else {
        return false;
    };
    if !susp.calls.iter().any(|c| call_is_subagent(&c.name)) {
        return false;
    }
    let is_replay = dialogue_count == susp.request_turn_items
        && chain.get(dialogue_count) == Some(&susp.request_chain);
    let is_same_timeline = susp.request_turn_items < dialogue_count
        && chain.get(susp.request_turn_items) == Some(&susp.request_chain);
    if is_replay || is_same_timeline {
        return false;
    }
    let is_task_notification = messages.last().is_some_and(|msg| {
        msg.get("role").and_then(Value::as_str) == Some("user")
            && parse_task_notification(&tool_text(msg.get("content").unwrap_or(&Value::Null)))
                .is_some()
    });
    !is_task_notification
}

fn latest_user_event_summary(messages: &[Value], opening_summary: &str) -> String {
    messages
        .iter()
        .rev()
        .find(|msg| {
            msg.get("role").and_then(Value::as_str) == Some("user") && has_real_user_text(msg)
        })
        .map(|msg| tool_text(msg.get("content").unwrap_or(&Value::Null)))
        .filter(|text| !text.trim().is_empty())
        .unwrap_or_else(|| opening_summary.to_string())
}

fn longest_suffix_prefix_overlap(prior_fps: &[String], next_fps: &[String]) -> usize {
    let max_len = prior_fps.len().min(next_fps.len());
    for len in (1..=max_len).rev() {
        if prior_fps[prior_fps.len() - len..] == next_fps[..len] {
            return len;
        }
    }
    0
}

fn merge_transcript_messages(
    prior_transcript: &[Value],
    turn_dialogue: &[Value],
    zero_prefix_attach: bool,
) -> Vec<Value> {
    if prior_transcript.is_empty() {
        return turn_dialogue.to_vec();
    }
    let prior_fps = fingerprints(prior_transcript);
    let dialogue_fps = fingerprints(turn_dialogue);
    let overlap = longest_suffix_prefix_overlap(&prior_fps, &dialogue_fps);
    if overlap > 0 {
        let mut merged = prior_transcript[..prior_transcript.len() - overlap].to_vec();
        merged.extend(turn_dialogue.iter().cloned());
        return merged;
    }
    if zero_prefix_attach {
        let mut merged = prior_transcript.to_vec();
        merged.extend(turn_dialogue.iter().cloned());
        return merged;
    }
    turn_dialogue.to_vec()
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
    if dialogue.is_empty() {
        return body.clone();
    }
    let prior_fps = fingerprints(prior_transcript);
    let dialogue_fps = fingerprints(&dialogue);
    let overlap = longest_suffix_prefix_overlap(&prior_fps, &dialogue_fps);
    let delta: Vec<Value> = if overlap > 0 {
        if overlap >= dialogue.len() || (!zero_prefix_attach && overlap == prior_transcript.len()) {
            return body.clone();
        }
        dialogue[overlap..].to_vec()
    } else if zero_prefix_attach {
        dialogue
    } else if prior_transcript.len() > dialogue.len() {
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

fn resumed_notice_from_block(blk: &ExtractedBlock) -> Option<ResumedNotice> {
    if blk.kind != "task-notice" || blk.block_id.is_empty() {
        return None;
    }
    let parsed = parse_task_notification(&blk.raw);
    let sum = parsed
        .as_ref()
        .map(|p| clean_single_line(&p.summary))
        .unwrap_or_default();
    Some(ResumedNotice {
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
    })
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
            if blk.kind != "task-notice"
                || blk.block_id.is_empty()
                || delivered_ids.contains(&blk.block_id)
                || !seen.insert(blk.block_id.clone())
            {
                continue;
            }
            if let Some(notice) = resumed_notice_from_block(blk) {
                out.push(notice);
            }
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

fn cooldown_slot_key(is_primary: bool, id: &str) -> String {
    if is_primary {
        "__primary__".to_string()
    } else {
        format!("slot:{id}")
    }
}

fn load_cooldown_from_db(dir: &std::path::Path, is_primary: bool, id: &str) -> (i64, String) {
    if !state_db_path(dir).is_file() {
        return (0, String::new());
    }
    let slot_key = cooldown_slot_key(is_primary, id);
    StateDb::open(dir)
        .ok()
        .and_then(|db| db.load_backend_cooldown(&slot_key).ok().flatten())
        .filter(|(until, _, _)| *until > now_ms())
        .map(|(until, reason, _)| (until, reason))
        .unwrap_or_else(|| (0, String::new()))
}

fn save_cooldown_to_db(
    dir: &std::path::Path,
    is_primary: bool,
    id: &str,
    until: i64,
    reason: &str,
) {
    let slot_key = cooldown_slot_key(is_primary, id);
    if let Ok(db) = StateDb::open(dir) {
        let _ = db.save_backend_cooldown(&slot_key, until, reason, now_ms());
    }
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
        let saved_cd = load_cooldown_from_db(dir, is_primary, &id);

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
        save_cooldown_to_db(dir, self.is_primary, &self.id, until, reason);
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
    force_shutdown: AtomicBool,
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
    subagent_parents: Mutex<HashMap<String, String>>,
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
        let saved_cd = load_cooldown_from_db(&dir, true, "");
        let default_vault = cfg.features.vault_redaction.then(|| {
            let built = if !dir.as_os_str().is_empty() {
                SessionVaultStore::with_state_dir(&dir).unwrap_or_else(|_| SessionVaultStore::new())
            } else {
                SessionVaultStore::new()
            };
            Arc::new(built)
        });
        let default_interceptor_chain = cfg.features.syscall_interceptors.then(|| {
            let mut chain = InterceptorChain::new();
            if let Some(vault) = default_vault.as_ref() {
                chain = chain.with(Arc::new(VaultSyscallInterceptor::new(vault.clone())));
            }
            Arc::new(chain)
        });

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
            vault_store: Mutex::new(default_vault.clone()),
            interceptor_chain: Mutex::new(default_interceptor_chain.clone()),
            ssh_auth: Mutex::new(None),
            opening_summaries: Mutex::new(HashMap::new()),
            shutting_down: AtomicBool::new(false),
            force_shutdown: AtomicBool::new(false),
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
            subagent_parents: Mutex::new(HashMap::new()),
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
            if let Some(vault) = default_vault {
                pool.set_vault_store(vault);
            }
            if let Some(chain) = default_interceptor_chain {
                pool.set_interceptor_chain(chain);
            }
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
            pool.set_vault_store(vault.clone());
        }
        if self.cfg.features.syscall_interceptors {
            let chain = Arc::new(
                InterceptorChain::new().with(Arc::new(VaultSyscallInterceptor::new(vault))),
            );
            self.set_interceptor_chain(chain);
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

    pub fn interceptor_chain(&self) -> Option<Arc<InterceptorChain>> {
        self.interceptor_chain.lock().ok().and_then(|g| g.clone())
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
        if let Ok(mut sp) = self.subagent_parents.lock() {
            sp.remove(sid);
            sp.retain(|_, parent| parent != sid);
        }
        if let Ok(mut tc) = self.trace_chains.lock() {
            tc.remove(sid);
        }
    }

    fn lookup_grafted_branch(
        &self,
        headers: &BTreeMap<String, String>,
        client_sess: &str,
        client_session_fp: &str,
        scope: &str,
        raw_scope: &str,
    ) -> Option<(String, BranchRecord)> {
        let mut seen: HashSet<&str> = HashSet::new();
        let candidates = [
            header_value(headers, MOLTEN_CLIENT_SCOPE_HEADER).map(str::trim),
            Some(client_sess.trim()),
            Some(client_session_fp.trim()),
            Some(scope.trim()),
            Some(raw_scope.trim()),
        ];
        for cand in candidates.into_iter().flatten() {
            if cand.is_empty() || !seen.insert(cand) {
                continue;
            }
            if let Some(record) = self.book.grafted_session_for_scope(cand) {
                return Some((cand.to_string(), record));
            }
        }
        None
    }

    fn bind_conv_graft(
        &self,
        conv_graft_key: &str,
        target_sid: &str,
        opening_hint: &str,
        scope: &str,
        raw_scope: &str,
    ) {
        if !conv_graft_key.is_empty() {
            if !self.book.all().iter().any(|b| b.session_id == target_sid) {
                let _ = self
                    .book
                    .ensure_external_session(Some(target_sid), opening_hint);
            }
            let _ = self
                .book
                .bind_client_scope_to_session(conv_graft_key, target_sid);
        }
        if let Ok(mut by_scope) = self.turns_by_scope.lock() {
            for key in [scope, raw_scope] {
                if key.is_empty() {
                    continue;
                }
                let mismatch = by_scope.get(key).is_some_and(|turn| {
                    turn.inner
                        .lock()
                        .map(|inner| inner.session_id != target_sid)
                        .unwrap_or(false)
                });
                if mismatch {
                    by_scope.remove(key);
                }
            }
        }
    }

    fn parent_session_for_subagent_internal(&self, session_id: &str) -> Option<String> {
        let sid = session_id.trim();
        if sid.is_empty() {
            return None;
        }
        self.subagent_parents
            .lock()
            .ok()
            .and_then(|map| map.get(sid).cloned())
    }

    fn is_subagent_session(&self, session_id: &str) -> bool {
        let sid = session_id.trim();
        !sid.is_empty()
            && self
                .subagent_parents
                .lock()
                .ok()
                .is_some_and(|map| map.contains_key(sid))
    }

    fn resolve_branch_selector(
        &self,
        selector: &str,
    ) -> Result<BranchRecord, SessionSelectorError> {
        self.book.resolve_session_selector(selector.trim())
    }

    fn record_subagent_parent(&self, child_sid: &str, parent_sid: &str) {
        let child = child_sid.trim();
        let parent = parent_sid.trim();
        if child.is_empty() || parent.is_empty() || child == parent {
            return;
        }
        if let Ok(mut map) = self.subagent_parents.lock() {
            map.insert(child.to_string(), parent.to_string());
        }
    }

    fn find_active_turn_for_selector(&self, sel: &str) -> Option<(String, Arc<ActiveTurn>)> {
        let guard = self.active_turns.lock().ok()?;
        if let Some(act) = guard.get(sel) {
            return Some((sel.to_string(), act.clone()));
        }
        if sel.eq_ignore_ascii_case("latest") {
            return guard
                .iter()
                .filter(|(k, act)| {
                    if k.trim().is_empty() || self.is_subagent_session(k) {
                        return false;
                    }
                    let inner_sid = act
                        .inner
                        .lock()
                        .map(|i| i.session_id.clone())
                        .unwrap_or_default();
                    !self.is_subagent_session(&inner_sid)
                })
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
    }

    fn find_suspended_subagent_parent(&self, workspace: Option<&str>) -> Option<String> {
        let raw_candidates: Vec<(String, i64)> = {
            let Ok(guard) = self.active_turns.lock() else {
                return None;
            };
            guard
                .iter()
                .filter_map(|(sid, act)| {
                    let key = sid.trim();
                    if key.is_empty() {
                        return None;
                    }
                    if !turn_has_suspended_subagent(act) {
                        return None;
                    }
                    let t0 = act.inner.lock().map(|i| i.t0).unwrap_or(0);
                    Some((key.to_string(), t0))
                })
                .collect()
        };
        if raw_candidates.is_empty() {
            return None;
        }
        let candidates: Vec<(String, Option<String>, i64)> = raw_candidates
            .into_iter()
            .map(|(sid, t0)| {
                let ws = self
                    .book
                    .session_workspace(&sid)
                    .and_then(|w| normalize_workspace_path(&w));
                (sid, ws, t0)
            })
            .collect();
        if let Some(req_ws) = workspace.and_then(normalize_workspace_path) {
            if let Some((sid, _, _)) = candidates
                .iter()
                .filter(|(_, p_ws, _)| p_ws.as_deref() == Some(req_ws.as_str()))
                .max_by(|a, b| a.2.cmp(&b.2).then_with(|| a.0.cmp(&b.0)))
            {
                return Some(sid.clone());
            }
            if candidates.len() == 1 && candidates[0].1.is_none() {
                return Some(candidates[0].0.clone());
            }
            return None;
        }
        (candidates.len() == 1).then(|| candidates[0].0.clone())
    }

    fn resolve_inherited_parent_plane(&self, parent_sid: &str) -> Option<ExecutionPlaneSpec> {
        let mut cursor = parent_sid.trim().to_string();
        let mut seen: HashSet<String> = HashSet::new();
        while !cursor.is_empty() && seen.insert(cursor.clone()) {
            if let Some(spec) = self
                .mcp_pool
                .as_ref()
                .and_then(|pool| pool.session_target_plane(&cursor))
            {
                return Some(spec);
            }
            if let Some(record) = self.book.plane_binding(&cursor)
                && let Some(first) = record.execution_planes.into_iter().next()
            {
                return Some(first);
            }
            if let Some(list) = self.plane_bindings().session_binding(&cursor)
                && let Some(first) = list.into_iter().next()
            {
                return Some(first);
            }
            match self.parent_session_for_subagent_internal(&cursor) {
                Some(next) => cursor = next,
                None => break,
            }
        }
        None
    }

    fn separated_plane_workspace_dir(&self, plane: Option<&ExecutionPlaneSpec>) -> Option<String> {
        let spec = plane?;
        let fabric = self
            .mcp_pool
            .as_ref()
            .and_then(|pool| pool.execution_fabric());
        let has_fabric_target = fabric
            .as_ref()
            .is_some_and(|reg| reg.has_fabric_target(&spec.id));
        if !spec.is_client_mcp() && !has_fabric_target {
            return None;
        }
        if let Some(reg) = fabric.as_ref()
            && let Some(ws) = reg
                .plane_execution_state(&spec.id)
                .workspace_root
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        {
            return Some(ws);
        }
        for key in ["cwd", "workdir", "workspace_root", "workspace"] {
            if let Some(ws) = spec
                .params
                .get(key)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return Some(ws.to_string());
            }
        }
        None
    }

    fn effective_vault_session_id(&self, session_id: &str) -> String {
        let sid = session_id.trim();
        if sid.is_empty() {
            return String::new();
        }
        self.parent_session_for_subagent_internal(sid)
            .filter(|parent| !parent.trim().is_empty() && parent != sid)
            .unwrap_or_else(|| sid.to_string())
    }

    fn scrub_replay_value(
        vault: &SessionVaultStore,
        session_id: &str,
        tool_name: &str,
        value: &mut Value,
    ) {
        match value {
            Value::String(text) => {
                let scrubbed = vault.scrub_inbound_text(session_id, tool_name, text);
                if scrubbed != *text {
                    *text = scrubbed;
                }
            }
            Value::Array(items) => {
                for item in items {
                    Self::scrub_replay_value(vault, session_id, tool_name, item);
                }
            }
            Value::Object(map) => {
                for (key, val) in map.iter_mut() {
                    if matches!(
                        key.as_str(),
                        "role" | "type" | "id" | "tool_call_id" | "name"
                    ) {
                        continue;
                    }
                    Self::scrub_replay_value(vault, session_id, tool_name, val);
                }
            }
            _ => {}
        }
    }

    fn scrub_transcript_value(vault: &SessionVaultStore, session_id: &str, value: &mut Value) {
        Self::scrub_replay_value(vault, session_id, "session_transcript", value);
    }

    fn scrub_replay_body(&self, session_id: &str, tool_name: &str, mut body: Value) -> Value {
        let Some(vault) = self.vault_store() else {
            return body;
        };
        let scope_sid = self.effective_vault_session_id(session_id);
        if scope_sid.is_empty() {
            return body;
        }
        if let Some(messages) = body.get_mut("messages").and_then(Value::as_array_mut) {
            for msg in messages {
                Self::scrub_replay_value(&vault, &scope_sid, tool_name, msg);
            }
        }
        body
    }

    fn scrub_and_truncate_summary(&self, session_id: &str, tool_name: &str, raw: &str) -> String {
        let scrubbed = match self.vault_store() {
            Some(vault) => {
                let scope_sid = self.effective_vault_session_id(session_id);
                vault.scrub_inbound_text(&scope_sid, tool_name, raw)
            }
            None => raw.to_string(),
        };
        let collapsed = scrubbed
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .collect::<Vec<_>>()
            .join(" ");
        let chars: Vec<char> = collapsed.chars().collect();
        if chars.len() <= MAX_LEDGER_SUMMARY_CHARS {
            collapsed
        } else {
            let mut out: String = chars[..MAX_LEDGER_SUMMARY_CHARS.saturating_sub(1)]
                .iter()
                .collect();
            out.push('…');
            out
        }
    }

    fn record_session_ledger_event(
        &self,
        session_id: &str,
        kind: SessionEventKind,
        plane_id: Option<String>,
        tool_name: Option<String>,
        raw_summary: &str,
        payload: Option<Value>,
    ) {
        let sid = session_id.trim();
        if sid.is_empty() {
            return;
        }
        let (ledger_sid, subagent_sid) = match self.parent_session_for_subagent_internal(sid) {
            Some(parent) if parent != sid => (parent, Some(sid.to_string())),
            _ => (sid.to_string(), None),
        };
        let tool_label = tool_name.as_deref().unwrap_or("session_event");
        let summary = self.scrub_and_truncate_summary(&ledger_sid, tool_label, raw_summary);
        let _ = self.book.append_session_event(
            &ledger_sid,
            kind,
            plane_id,
            tool_name,
            None,
            subagent_sid,
            summary,
            payload,
        );
    }

    fn session_remote_active_calls(&self, session_id: &str) -> Vec<String> {
        let Some(fabric) = self
            .mcp_pool
            .as_ref()
            .and_then(|pool| pool.execution_fabric())
        else {
            return Vec::new();
        };
        fabric.session_active_calls(session_id)
    }

    fn direct_session_execution_phase(&self, session_id: &str) -> SessionExecutionPhase {
        if !self.session_remote_active_calls(session_id).is_empty() {
            return SessionExecutionPhase::ExecutingRemote;
        }
        let (is_suspended, is_reasoning) = self
            .active_turns
            .lock()
            .ok()
            .and_then(|turns| turns.get(session_id).cloned())
            .and_then(|turn| {
                turn.inner.lock().ok().map(|inner| {
                    (
                        inner.suspended.is_some(),
                        !inner.finished && inner.suspended.is_none(),
                    )
                })
            })
            .unwrap_or((false, false));
        let is_busy = self
            .busy_sessions
            .lock()
            .ok()
            .is_some_and(|bs| bs.contains(session_id));
        if is_suspended {
            SessionExecutionPhase::WaitingClient
        } else if is_reasoning || is_busy {
            SessionExecutionPhase::Reasoning
        } else {
            SessionExecutionPhase::Idle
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
                if sel.eq_ignore_ascii_case("latest")
                    && (self.is_subagent_session(key) || self.is_subagent_session(&effective))
                {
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
            let latest_book = self.resolve_branch_selector("latest").ok();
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
        self.interceptor_chain()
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
            for state in fabric.plane_execution_states() {
                if state.endpoint_url.is_some() {
                    ensure_base(&state.plane_id);
                }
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
            })
            .or_else(|| {
                session_id
                    .and_then(|sid| self.parent_session_for_subagent_internal(sid))
                    .and_then(|parent_sid| self.resolve_inherited_parent_plane(&parent_sid))
                    .map(|spec| vec![spec])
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
        let fp = (!client_session_fp.is_empty() && !self.is_subagent_session(session_id))
            .then_some(client_session_fp);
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
        save_cooldown_to_db(&self.dir, true, "", until, reason);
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

    fn model_has_explicit_slot_prefix(&self, requested: &str) -> bool {
        let trimmed = requested.trim();
        let stripped = trimmed.strip_prefix("molten/").unwrap_or(trimmed);
        self.backends.iter().any(|slot| {
            let slash_prefix = format!("{}/", slot.id);
            let colon_prefix = format!("{}:", slot.id);
            stripped.starts_with(&slash_prefix) || stripped.starts_with(&colon_prefix)
        })
    }

    fn is_gemini_api_routable_model(&self, requested: &str) -> bool {
        let trimmed = requested.trim();
        let stripped = trimmed.strip_prefix("molten/").unwrap_or(trimmed);
        let stripped_lower = stripped.to_ascii_lowercase();
        let tail = stripped.rsplit('/').next().unwrap_or(stripped).trim();
        let lower = tail.to_ascii_lowercase();
        if lower.is_empty() {
            return false;
        }
        if lower == "gemini"
            || lower.starts_with("gemini-")
            || lower.starts_with("gemini_")
            || stripped_lower.starts_with("gemini-api/")
            || stripped_lower.starts_with("gemini_api/")
        {
            return true;
        }
        if self.models.lock().ok().is_some_and(|g| {
            g.iter().any(|entry| {
                entry.id.eq_ignore_ascii_case(tail) || entry.id.eq_ignore_ascii_case(stripped)
            })
        }) {
            return true;
        }
        matches!(lower.as_str(), "auto" | "default")
            && self
                .backends
                .first()
                .is_some_and(|slot| slot.driver.kind() == UpstreamKind::GeminiApi)
    }

    pub fn resolve_backend_model(
        &self,
        requested: &str,
        explicit_effort: Option<&str>,
    ) -> Option<(Arc<BackendSlot>, ResolvedModel)> {
        let trimmed = requested.trim();
        let is_implicit_auto = trimmed.is_empty();
        let stripped = if is_implicit_auto {
            "auto"
        } else {
            trimmed.strip_prefix("molten/").unwrap_or(trimmed)
        };
        let is_auto_alias = |cand: &str| {
            let tail = cand.rsplit('/').next().unwrap_or(cand).trim();
            let lower = tail.to_ascii_lowercase();
            let (base, _) = strip_effort_suffix(&lower);
            matches!(base, "auto" | "default")
        };
        if !is_implicit_auto {
            for slot in &self.backends {
                let slash_prefix = format!("{}/", slot.id);
                let colon_prefix = format!("{}:", slot.id);
                if let Some(rest) = stripped
                    .strip_prefix(&slash_prefix)
                    .or_else(|| stripped.strip_prefix(&colon_prefix))
                {
                    let cand = if rest.trim().is_empty() { "auto" } else { rest };
                    return resolve_model_for_slot(slot, cand, explicit_effort)
                        .or_else(|| {
                            is_auto_alias(cand)
                                .then(|| fallback_model_for_slot(slot))
                                .flatten()
                        })
                        .map(|m| (slot.clone(), m));
                }
            }
        }
        for slot in &self.backends {
            if let Some(m) = resolve_model_for_slot(slot, stripped, explicit_effort).or_else(|| {
                is_auto_alias(stripped)
                    .then(|| fallback_model_for_slot(slot))
                    .flatten()
            }) {
                return Some((slot.clone(), m));
            }
        }
        None
    }

    fn failover_chain_slots(&self, primary: &BackendSlot) -> Vec<Arc<BackendSlot>> {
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
            out.push(slot);
        }
        out
    }

    fn resolve_failover_candidates(
        &self,
        primary: &Arc<BackendSlot>,
        requested_model: &str,
        explicit_effort: Option<&str>,
    ) -> Vec<(Arc<BackendSlot>, ResolvedModel)> {
        let mut out = Vec::new();
        for slot in self.failover_chain_slots(primary) {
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

    fn migrate_session_events_or_err(
        &self,
        old_session_id: &str,
        new_session_id: &str,
        why: &str,
    ) -> Result<(), String> {
        let old_sid = old_session_id.trim();
        let new_sid = new_session_id.trim();
        if old_sid.is_empty() || new_sid.is_empty() || old_sid == new_sid {
            return Ok(());
        }
        self.book
            .migrate_session_events(old_sid, new_sid)
            .map_err(|err| {
                let msg =
                    format!("failed to migrate session events from {old_sid} to {new_sid}: {err}");
                self.logger.record(json!({
                    "rid": "-",
                    "how": "session_events_migrate_failed",
                    "why": why,
                    "status": 500,
                    "old_session": old_sid,
                    "session": new_sid,
                    "err": err.to_string(),
                }));
                msg
            })
    }

    fn release_failed_replacement_session(self: &Arc<Self>, old_sid: &str, new_sid: &str) {
        let target = new_sid.trim();
        if target.is_empty() || target == old_sid.trim() {
            return;
        }
        if let Some(pool) = &self.mcp_pool {
            pool.release_live_session(target, "migrate_failed");
        }
        if !self.has_committed_branch(target) {
            if let Ok(mut bs) = self.busy_sessions.lock() {
                bs.remove(target);
            }
            if let Ok(mut bo) = self.busy_owners.lock() {
                bo.remove(target);
            }
            self.discard_session(target.to_string());
        }
    }

    fn migrate_session_id_references(&self, old_session_id: &str, new_session_id: &str) {
        let old_sid = old_session_id.trim();
        let new_sid = new_session_id.trim();
        if old_sid.is_empty() || new_sid.is_empty() || old_sid == new_sid {
            return;
        }
        let bs = self.busy_sessions.lock();
        let bo = self.busy_owners.lock();
        let sp = self.subagent_parents.lock();
        if let Ok(mut bs) = bs
            && bs.remove(old_sid)
        {
            bs.insert(new_sid.to_string());
        }
        if let Ok(mut bo) = bo
            && let Some(owner) = bo.remove(old_sid)
        {
            bo.insert(new_sid.to_string(), owner);
        }
        if let Ok(mut sp) = sp {
            if let Some(parent) = sp.remove(old_sid)
                && parent != new_sid
            {
                sp.insert(new_sid.to_string(), parent);
            }
            for parent in sp.values_mut() {
                if parent.as_str() == old_sid {
                    *parent = new_sid.to_string();
                }
            }
        }
    }

    fn finish_migrate_failure(
        &self,
        backend: &BackendSlot,
        sink: &Arc<Mutex<TurnSink>>,
        err_msg: &str,
        mut base: Map<String, Value>,
        t0: i64,
    ) {
        base.insert("backend".into(), json!(backend.id));
        base.insert("ms".into(), json!(now_ms() - t0));
        base.insert("status".into(), json!(500));
        base.insert("err".into(), json!(err_msg));
        self.logger.record(Value::Object(base));
        if let Ok(mut s) = sink.lock() {
            s.finish_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "api_error",
                err_msg,
                Vec::new(),
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn adopt_switched_session(
        self: &Arc<Self>,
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
    ) -> Result<(), String> {
        if !old_session_id.is_empty() && old_session_id != session_id {
            let staging = format!("{old_session_id}::vault-stage");
            if let Err(err) = self.migrate_session_events_or_err(old_session_id, session_id, why) {
                self.move_staged_session_vault(&staging, old_session_id);
                self.release_failed_replacement_session(old_session_id, session_id);
                return Err(err);
            }
            if let Some(vault) = self.vault_store() {
                vault.migrate_session(old_session_id, session_id);
            }
            self.move_staged_session_vault(&staging, session_id);
            if let Ok(mut at) = self.active_turns.lock() {
                if at.get(old_session_id).is_some_and(|t| Arc::ptr_eq(t, act)) {
                    at.remove(old_session_id);
                }
                if !session_id.is_empty() {
                    at.insert(session_id.to_string(), act.clone());
                }
            }
            self.migrate_session_id_references(old_session_id, session_id);
            if let Ok(mut os) = self.opening_summaries.lock()
                && let Some(summary) = os.remove(old_session_id)
                && !session_id.is_empty()
            {
                os.insert(session_id.to_string(), summary);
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
        Ok(())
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
        let synthesized =
            synthesize_full_body_from_transcript(body, prior_transcript, zero_prefix_attach);
        let full_body = if !old_session_id.is_empty() {
            self.scrub_replay_body(old_session_id, "failover_replay", synthesized)
        } else {
            synthesized
        };
        let vault_staging =
            (!old_session_id.is_empty()).then(|| self.stage_session_vault(old_session_id));
        if !old_session_id.is_empty() {
            if let Ok(mut bs) = self.busy_sessions.lock() {
                bs.remove(old_session_id);
            }
            mcp_pool.release_live_session(old_session_id, "failover");
        }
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
                    plane_workspace_dir: self.separated_plane_workspace_dir(target_plane),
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
                if slot.is_cooling_down().is_some() {
                    continue;
                }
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
        let (sid, calls, payload, usage, sink_opt, gate_key, gate_token, round, log_val) = {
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
                inner.session_id.clone(),
                live_calls,
                payload,
                usage,
                sink_opt,
                inner.gate_key.clone(),
                inner.gate_token,
                round,
                Value::Object(log_map),
            )
        };
        self.release_gate(&gate_key, gate_token);
        let tool_names: Vec<String> = calls.iter().map(|c| c.name.clone()).collect();
        if !sid.is_empty() && !tool_names.is_empty() {
            let plane_id = self
                .mcp_pool
                .as_ref()
                .and_then(|pool| pool.session_target_plane(&sid))
                .map(|p| p.id);
            let summary = format!("suspended tools: {}", tool_names.join(", "));
            self.record_session_ledger_event(
                &sid,
                SessionEventKind::ToolSuspend,
                plane_id,
                tool_names.first().cloned(),
                &summary,
                Some(json!({ "tools": tool_names, "round": round })),
            );
        }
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
                Some(plane) => mcp_pool.acquire_plane_pool_with_control(
                    &backend.id,
                    per_session,
                    plane,
                    &raw_tools,
                    Some(cp_snap.clone()),
                ),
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
                driver.cancel(&sid);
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
                    driver.cancel(&sid);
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

            if aborted_flag.load(Ordering::Acquire) {
                driver.cancel(&sid);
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
        client_abort: Arc<ClientAbort>,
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

            if client_abort.is_aborted() {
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
                if client_abort.is_aborted() {
                    driver.cancel(&sid);
                    if let Ok(mut b) = this.busy_sessions.lock() {
                        b.remove(&sid);
                    }
                    this.discard_session(sid);
                    return Err(DriverError::ClientGone);
                }
                if let Err(e) = driver.set_model(&sid, &eph_model.id).await {
                    if let Ok(mut b) = this.busy_sessions.lock() {
                        b.remove(&sid);
                    }
                    this.discard_session(sid);
                    return Err(e);
                }
                if client_abort.is_aborted() {
                    driver.cancel(&sid);
                    if let Ok(mut b) = this.busy_sessions.lock() {
                        b.remove(&sid);
                    }
                    this.discard_session(sid);
                    return Err(DriverError::ClientGone);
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
                        if client_abort.is_aborted() {
                            driver.cancel(&sid);
                            if let Ok(mut b) = this.busy_sessions.lock() {
                                b.remove(&sid);
                            }
                            this.discard_session(sid);
                            Err(DriverError::ClientGone)
                        } else {
                            let ready_wait_ms = backend.mcp_ready_wait_ms;
                            let mut preload_timed_out = false;
                            if ready_wait_ms > 0 && mcp_pool.get_pool_held_fp(&pool.token).is_none()
                            {
                                let (ready, _, _) = mcp_pool
                                    .wait_for_mcp_ready(
                                        &pool.token,
                                        ready_wait_ms,
                                        &client_abort.flag,
                                    )
                                    .await;
                                if client_abort.is_aborted() {
                                    driver.cancel(&sid);
                                    if let Ok(mut b) = this.busy_sessions.lock() {
                                        b.remove(&sid);
                                    }
                                    this.discard_session(sid);
                                    return this.handle_driver_failure(
                                        &backend,
                                        &sink,
                                        &DriverError::ClientGone,
                                        base,
                                        t0,
                                    );
                                }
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
                                let vault = this.vault_store();
                                let vault_scope_sid = this.effective_vault_session_id(&sid);
                                let _ = this.context_store.persist_context_blocks_with_vault(
                                    &sid,
                                    &turn.extracted_blocks,
                                    &rid,
                                    vault.as_deref(),
                                    Some(&vault_scope_sid),
                                );
                                match driver.set_model(&sid, &eph_model.id).await {
                                    Ok(()) => {
                                        if client_abort.is_aborted() {
                                            driver.cancel(&sid);
                                            if let Ok(mut b) = this.busy_sessions.lock() {
                                                b.remove(&sid);
                                            }
                                            this.discard_session(sid);
                                            Err(DriverError::ClientGone)
                                        } else {
                                            Ok(sid)
                                        }
                                    }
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
            let aborted_cb = client_abort.flag.clone();
            spawn_sse_keepalive(
                &sink,
                SSE_KEEPALIVE_INTERVAL,
                SSE_FIRST_PAYLOAD_KEEPALIVE_DELAY,
                Some(KeepaliveAbort::Client(client_abort.clone())),
            );
            let prompt_res = if client_abort.is_aborted() {
                driver.cancel(&sid);
                Err(DriverError::ClientGone)
            } else {
                let mut prompt_fut = std::pin::pin!(driver.prompt(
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
                ));
                let abort_notified = client_abort.notify.notified();
                tokio::pin!(abort_notified);
                tokio::select! {
                    res = &mut prompt_fut => res,
                    _ = &mut abort_notified => {
                        driver.cancel(&sid);
                        Err(DriverError::ClientGone)
                    }
                }
            };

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
                    if client_abort.is_aborted() {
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
                    let model_label = base
                        .get("model")
                        .and_then(Value::as_str)
                        .map(rate_limit_model_label)
                        .unwrap_or_default();
                    backend.cool_down(&self.dir, 60_000, "rate_limited");
                    base.insert("status".into(), json!(429));
                    base.insert("err".into(), json!(msg));
                    let quota_msg = if model_label.is_empty() {
                        format!("upstream quota/rate limit: {msg}")
                    } else {
                        format!("upstream quota/rate limit ({model_label}): {msg}")
                    };
                    self.logger.record(Value::Object(base));
                    if let Ok(mut s) = sink.lock() {
                        s.finish_error(
                            StatusCode::TOO_MANY_REQUESTS,
                            "rate_limit_error",
                            &quota_msg,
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
                let model_label = body
                    .get("model")
                    .and_then(Value::as_str)
                    .map(rate_limit_model_label)
                    .unwrap_or_default();
                let cooling_msg = if model_label.is_empty() {
                    format!("cooling down ({reason})")
                } else {
                    format!("cooling down ({reason}) for {model_label}")
                };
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
                        body: format_error_body(protocol, 429, "rate_limit_error", &cooling_msg),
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
            if self.gemini_api.is_some() && self.is_gemini_api_routable_model(&requested_model) {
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
                let model_label = rate_limit_model_label(&requested_model);
                let cooling_msg = if model_label.is_empty() {
                    format!("backend {} cooling down ({reason})", backend_slot.id)
                } else {
                    format!(
                        "backend {} cooling down ({reason}) for {model_label}",
                        backend_slot.id
                    )
                };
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
                        body: format_error_body(protocol, 429, "rate_limit_error", &cooling_msg),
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
                    client_abort.clone(),
                )
                .await,
                Vec::new(),
            );
        }

        let raw_opening = opening_of(&messages);
        let activate_header = header_value(&headers, MOLTEN_ACTIVATE_HEADER).is_some_and(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes"
            )
        });
        let mut activate_requested = activate_header;
        let mut activate_trigger: Option<&'static str> =
            activate_header.then_some("explicit_header");
        if let Some(idx) = messages
            .iter()
            .rposition(|msg| msg.get("role").and_then(Value::as_str) == Some("user"))
        {
            let mut updated = messages[idx].clone();
            if strip_inline_activate_message(&mut updated).is_some() {
                activate_requested = true;
                if activate_trigger.is_none() {
                    activate_trigger = Some("inline_directive");
                }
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
        let raw_scope = conversation_scope(&raw_opening, &client_session_fp);
        let opening = opening_of(&messages);
        let scope = conversation_scope(&opening, &client_session_fp);
        let conv_graft_key = if !raw_scope.is_empty() {
            raw_scope.as_str()
        } else {
            client_session_fp.as_str()
        };
        let dialogue_count = body_messages(&messages).len();
        let fps = fingerprints(&messages);
        let chain = chain_of(&fps);

        if let Some(tok) = extract_trailing_tool_graft_token(&messages)
            && let Some(target_sid) = self.book.consume_graft_token(&tok)
        {
            self.bind_conv_graft(
                conv_graft_key,
                &target_sid,
                &raw_opening,
                &scope,
                &raw_scope,
            );
            if explicit_session_id.is_none() && conv_graft_key.is_empty() {
                explicit_session_id = Some(target_sid);
            }
        }

        let mut detached_parent_sid: Option<String> = None;
        if activate_requested {
            let had_explicit_session = explicit_session_id.is_some();
            let was_explicit_latest = explicit_session_id
                .as_deref()
                .is_some_and(|s| s.trim().eq_ignore_ascii_case("latest"));
            let trigger = activate_trigger.unwrap_or("explicit_header");
            let initiator_scope = digest16(&raw_scope);
            let scope_active_turn = self.turns_by_scope.lock().ok().and_then(|by_scope| {
                by_scope
                    .get(&scope)
                    .or_else(|| {
                        if raw_scope != scope {
                            by_scope.get(&raw_scope)
                        } else {
                            None
                        }
                    })
                    .cloned()
            });
            let scope_active_sid = scope_active_turn
                .as_ref()
                .and_then(|turn| turn.inner.lock().ok().map(|inner| inner.session_id.clone()))
                .filter(|sid| !sid.trim().is_empty());
            let grafted_hit = self.lookup_grafted_branch(
                &headers,
                &client_sess,
                &client_session_fp,
                &scope,
                &raw_scope,
            );

            let mut suppressed_as_subagent = false;
            if !had_explicit_session {
                let mut candidates: Vec<(String, Arc<ActiveTurn>)> = Vec::new();
                if let (Some(sid), Some(turn)) =
                    (scope_active_sid.as_ref(), scope_active_turn.as_ref())
                {
                    candidates.push((sid.clone(), turn.clone()));
                }
                if let Some((_, graft)) = grafted_hit.as_ref()
                    && !candidates.iter().any(|(sid, _)| sid == &graft.session_id)
                    && let Some(pair) = self
                        .find_active_turn_for_selector(&graft.session_id)
                        .or_else(|| {
                            self.resolve_branch_selector(&graft.session_id)
                                .ok()
                                .and_then(|b| {
                                    self.active_turns
                                        .lock()
                                        .ok()
                                        .and_then(|at| at.get(&b.session_id).cloned())
                                        .map(|act| (b.session_id, act))
                                })
                        })
                {
                    candidates.push(pair);
                }
                if let Some((parent_sid, _)) = candidates.into_iter().find(|(_, act)| {
                    should_detach_as_subagent(act, &messages, &chain, dialogue_count)
                }) {
                    self.logger.record(json!({
                        "rid": rid,
                        "event": "activate_ignored_subagent",
                        "triggerSource": trigger,
                        "initiatorScope": initiator_scope,
                        "parentSessionId": parent_sid,
                        "explicitTarget": false,
                    }));
                    detached_parent_sid = Some(parent_sid);
                    explicit_session_id = None;
                    activate_requested = false;
                    suppressed_as_subagent = true;
                }
            }

            if !suppressed_as_subagent {
                let target_sel: Option<String> = if let Some(sel) = explicit_session_id.clone() {
                    Some(sel)
                } else if let Some(active_sid) = scope_active_sid {
                    Some(active_sid)
                } else if let Some((_, graft)) = grafted_hit {
                    Some(graft.session_id)
                } else {
                    let legacy_chain = legacy_chain_of(&messages);
                    self.book
                        .resolve(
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
                        )
                        .map(|b| b.session_id)
                };
                match target_sel {
                    Some(sel) => {
                        if let Ok(outcome) = self.activate_session(&sel) {
                            if !had_explicit_session || was_explicit_latest {
                                explicit_session_id = Some(outcome.session_id.clone());
                            }
                            self.bind_conv_graft(
                                conv_graft_key,
                                &outcome.session_id,
                                &raw_opening,
                                &scope,
                                &raw_scope,
                            );
                            let audit_payload = json!({
                                "initiatorScope": initiator_scope,
                                "targetSessionId": outcome.session_id,
                                "triggerSource": trigger,
                                "explicitTarget": had_explicit_session,
                                "preemptedInFlight": outcome.preempted_in_flight,
                                "clearedPendingSuspend": outcome.cleared_pending_suspend,
                            });
                            self.logger.record(json!({
                                "rid": rid,
                                "event": "session_preempted",
                                "initiatorScope": initiator_scope,
                                "targetSessionId": outcome.session_id,
                                "triggerSource": trigger,
                                "explicitTarget": had_explicit_session,
                                "preemptedInFlight": outcome.preempted_in_flight,
                                "clearedPendingSuspend": outcome.cleared_pending_suspend,
                            }));
                            let _ = self.book.append_session_event(
                                &outcome.session_id,
                                SessionEventKind::SessionPreempted,
                                None,
                                None,
                                None,
                                None,
                                format!(
                                    "session preempted via {trigger} (in_flight={}, cleared_suspend={})",
                                    outcome.preempted_in_flight, outcome.cleared_pending_suspend
                                ),
                                Some(audit_payload),
                            );
                        }
                    }
                    None => {
                        self.logger.record(json!({
                            "rid": rid,
                            "event": "activate_ignored_no_target",
                            "triggerSource": trigger,
                            "initiatorScope": initiator_scope,
                            "explicitTarget": false,
                        }));
                    }
                }
            }
        }
        let candidate_parent_sel = explicit_session_id.clone().or_else(|| {
            self.lookup_grafted_branch(
                &headers,
                &client_sess,
                &client_session_fp,
                &scope,
                &raw_scope,
            )
            .map(|(_, graft)| graft.session_id)
        });
        if !activate_requested
            && detached_parent_sid.is_none()
            && let Some(sel) = candidate_parent_sel.as_deref()
            && let Some((parent_sid, parent_act)) =
                self.find_active_turn_for_selector(sel).or_else(|| {
                    self.resolve_branch_selector(sel).ok().and_then(|b| {
                        self.active_turns
                            .lock()
                            .ok()
                            .and_then(|at| at.get(&b.session_id).cloned())
                            .map(|act| (b.session_id, act))
                    })
                })
            && should_detach_as_subagent(&parent_act, &messages, &chain, dialogue_count)
        {
            detached_parent_sid = Some(parent_sid);
            explicit_session_id = None;
        }
        let gate_key = match &explicit_session_id {
            Some(sel) => {
                let resolved_sid = self.resolve_branch_selector(sel).ok().map(|b| b.session_id);
                format!("attach:{}", resolved_sid.as_deref().unwrap_or(sel))
            }
            None => {
                if detached_parent_sid.is_none()
                    && let Some((_, graft)) = self.lookup_grafted_branch(
                        &headers,
                        &client_sess,
                        &client_session_fp,
                        &scope,
                        &raw_scope,
                    )
                {
                    format!("attach:{}", graft.session_id)
                } else {
                    scope
                }
            }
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
            raw_scope,
            gate_key,
            gate_token,
            client_session_fp,
            header_plane,
            inline_model_plane_selected,
            client_abort,
            explicit_session_id,
            detached_parent_sid,
            requested_model,
            explicit_effort,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_stateful_turn(
        self: &Arc<Self>,
        mut backend_slot: Arc<BackendSlot>,
        protocol: DownstreamProtocol,
        method: &str,
        url_path: &str,
        headers: BTreeMap<String, String>,
        body: Value,
        messages: Vec<Value>,
        rid: String,
        t0: i64,
        mut m: ResolvedModel,
        opening: String,
        raw_scope: String,
        gate_key: String,
        gate_token: u64,
        client_session_fp: String,
        header_plane: Option<ResolvedPlaneTarget>,
        inline_model_plane_selected: bool,
        client_abort: Arc<ClientAbort>,
        explicit_session_id: Option<String>,
        detached_parent_sid: Option<String>,
        requested_model: String,
        explicit_effort: Option<String>,
    ) -> (HttpOutcome, Vec<(String, String)>) {
        let driver = backend_slot.driver.clone();
        let mcp_pool = self.mcp_pool.as_ref().unwrap().clone();
        let mut mcp_only = backend_slot.mcp_only;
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
        let client_sess = client_session_of(&headers, &body);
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

        let resolve_branch = |ignore_attach_busy: bool| -> Result<
            (Option<BranchRecord>, Option<String>),
            AttachBranchErr,
        > {
            let check_graft_busy = |graft: BranchRecord,
                                    g_scope: String|
             -> Result<
                (Option<BranchRecord>, Option<String>),
                AttachBranchErr,
            > {
                let is_busy = !ignore_attach_busy
                    && self
                        .busy_sessions
                        .lock()
                        .map(|b| b.contains(&graft.session_id))
                        .unwrap_or(false);
                if is_busy {
                    Err(AttachBranchErr::Busy(Box::new(graft)))
                } else {
                    Ok((Some(graft), Some(g_scope)))
                }
            };
            if let Some(sid) = explicit_sid.as_deref() {
                match self.resolve_branch_selector(sid) {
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
                            Ok((Some(found), None))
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
                let exact_resolve = self.book.resolve(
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
                );
                let exact_resolve = match exact_resolve {
                    Some(found)
                        if detached_parent_sid.as_deref() == Some(found.session_id.as_str()) =>
                    {
                        None
                    }
                    other => other,
                };
                let grafted = if detached_parent_sid.is_none() {
                    self.lookup_grafted_branch(
                        &headers,
                        &client_sess,
                        &client_session_fp,
                        &scope,
                        &raw_scope,
                    )
                } else {
                    None
                };
                match (exact_resolve, grafted) {
                    (Some(found), Some((g_scope, graft)))
                        if found.session_id != graft.session_id =>
                    {
                        check_graft_busy(graft, g_scope)
                    }
                    (Some(found), Some((g_scope, _))) => Ok((Some(found), Some(g_scope))),
                    (Some(found), None) => Ok((Some(found), None)),
                    (None, Some((g_scope, graft))) => check_graft_busy(graft, g_scope),
                    (None, None) => Ok((None, None)),
                }
            }
        };

        let find_active_by_selector = |sel: &str| -> Option<(String, Arc<ActiveTurn>)> {
            self.find_active_turn_for_selector(sel)
        };

        let (mut branch, mut matched_graft_scope, explicit_active_sid): (
            Option<BranchRecord>,
            Option<String>,
            Option<String>,
        ) = match resolve_branch(false) {
            Ok((found, g_scope)) => (found, g_scope, None),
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
                        body: format_error_body(protocol, 400, "invalid_request_error", &message),
                    },
                    Vec::new(),
                );
            }
            Err(AttachBranchErr::NotFound(sid)) => {
                if let Some((matched_sid, act)) = find_active_by_selector(&sid) {
                    if suspended_turn_can_resume(&act, &messages) {
                        (
                            self.book.resolve_session_selector(&matched_sid).ok(),
                            None,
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
                    (None, None, None)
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
                    (Some(*found), None, Some(sid))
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

        let find_active =
            |br: &Option<BranchRecord>, graft_scope: &Option<String>| -> Option<Arc<ActiveTurn>> {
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
                if explicit_sid.is_some() || graft_scope.is_some() {
                    return None;
                }
                let act = self
                    .turns_by_scope
                    .lock()
                    .ok()
                    .and_then(|m| m.get(&scope).cloned())?;
                if detached_parent_sid.as_deref().is_some_and(|parent_sid| {
                    act.inner
                        .lock()
                        .map(|inner| inner.session_id == parent_sid)
                        .unwrap_or(false)
                }) {
                    return None;
                }
                Some(act)
            };

        let mut active = find_active(&branch, &matched_graft_scope);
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
                if let Ok((b, gs)) = resolve_branch(false) {
                    branch = b;
                    matched_graft_scope = gs;
                } else {
                    branch = None;
                    matched_graft_scope = None;
                }
                active = find_active(&branch, &matched_graft_scope);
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
                                let vault = self.vault_store();
                                let vault_scope_sid = self.effective_vault_session_id(&sid);
                                let _ = self.context_store.persist_context_blocks_with_vault(
                                    &sid,
                                    &entry_blocks,
                                    &rid,
                                    vault.as_deref(),
                                    Some(&vault_scope_sid),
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
                            let mut resumed_notices = extract_resumed_notices(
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

                            let mut seen_notice_ids: HashSet<String> =
                                resumed_notices.iter().map(|n| n.block_id.clone()).collect();
                            let mut all_tool_notice_blocks: Vec<ExtractedBlock> = Vec::new();
                            let mut prepared_results: Vec<(String, bool)> =
                                Vec::with_capacity(susp_taken.calls.len());
                            for call in &susp_taken.calls {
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
                                let (clean_raw_res, tool_notice_blocks) =
                                    extract_trailing_tool_task_notifications(&raw_res);
                                if !tool_notice_blocks.is_empty() {
                                    for blk in &tool_notice_blocks {
                                        if let Some(notice) = resumed_notice_from_block(blk)
                                            && !inner
                                                .delivered_notice_ids
                                                .contains(&notice.block_id)
                                            && seen_notice_ids.insert(notice.block_id.clone())
                                        {
                                            resumed_notices.push(notice);
                                        }
                                    }
                                    all_tool_notice_blocks.extend(tool_notice_blocks);
                                }
                                prepared_results.push((clean_raw_res, is_err));
                            }
                            if !all_tool_notice_blocks.is_empty() {
                                self.task_ledger
                                    .ingest_blocks(&all_tool_notice_blocks, Some(&sid));
                            }

                            let notice_blk = if inner.interrupt.is_none() {
                                format_resumed_notice_block(&resumed_notices)
                            } else {
                                None
                            };
                            let preferred_notice_idx = notice_blk.as_ref().and_then(|_| {
                                susp_taken
                                    .calls
                                    .iter()
                                    .enumerate()
                                    .filter(|(_, call)| call.is_live())
                                    .min_by_key(|(idx, _)| prepared_results[*idx].0.len())
                                    .map(|(idx, _)| idx)
                            });
                            let mut dispatch_order: Vec<usize> =
                                (0..susp_taken.calls.len()).collect();
                            if let Some(pref_idx) = preferred_notice_idx {
                                dispatch_order.retain(|&idx| idx != pref_idx);
                                dispatch_order.insert(0, pref_idx);
                            }
                            let mut notice_delivered = false;

                            for c_idx in dispatch_order {
                                let call = &susp_taken.calls[c_idx];
                                let (clean_raw_res, is_err) = &prepared_results[c_idx];
                                let is_err = *is_err;
                                if !is_err {
                                    self.task_ledger.register_handle(
                                        clean_raw_res,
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
                                    mcp_pool.answer_call(call, clean_raw_res, is_err, extra_blks);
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
                                            .unwrap_or_else(|| clean_raw_res.clone()),
                                    });
                                }
                            }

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

                            if inner.interrupt.is_none() {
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
                    if let Ok((b, gs)) = resolve_branch(false) {
                        branch = b;
                        matched_graft_scope = gs;
                    } else {
                        branch = None;
                        matched_graft_scope = None;
                    }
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
        let zero_prefix_attach = (explicit_sid.is_some() || matched_graft_scope.is_some())
            && branch.is_some()
            && !prefix_anchor_matches;

        let explicit_slot_requested = self.model_has_explicit_slot_prefix(&requested_model);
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
                let sticky_failover = (!explicit_slot_requested)
                    .then(|| {
                        self.failover_chain_slots(&backend_slot)
                            .into_iter()
                            .find(|slot| slot.id == prev_bid && slot.is_cooling_down().is_none())
                    })
                    .flatten()
                    .and_then(|slot| {
                        resolve_model_for_slot(&slot, &requested_model, explicit_effort.as_deref())
                            .map(|sticky_m| (slot, sticky_m))
                    });
                if let Some((sticky_slot, sticky_m)) = sticky_failover {
                    backend_slot = sticky_slot;
                    m = sticky_m;
                    mcp_only = backend_slot.mcp_only;
                } else {
                    superseded_branch = branch.take();
                    switched_backend = true;
                }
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

        let mut saved_client_fp = if !client_session_fp.is_empty() {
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
        let effective_parent_sid: Option<String> = detached_parent_sid
            .clone()
            .or_else(|| {
                plane_lookup_sid.and_then(|sid| self.parent_session_for_subagent_internal(sid))
            })
            .or_else(|| {
                if branch.is_none() && matched_graft_scope.is_none() {
                    self.find_suspended_subagent_parent(resolved_workspace.as_deref())
                } else {
                    None
                }
            });
        if effective_parent_sid.is_some() {
            saved_client_fp.clear();
        }
        let explicit_child_bound = plane_lookup_sid.is_some_and(|sid| {
            self.book
                .plane_binding(sid)
                .is_some_and(|record| !record.execution_planes.is_empty())
                || self
                    .plane_bindings()
                    .session_binding(sid)
                    .is_some_and(|list| !list.is_empty())
        });
        let mut inherited_plane_from_parent = false;
        let resolved_target: ResolvedPlaneTarget = if header_plane.is_none()
            && !explicit_child_bound
            && let Some(parent_sid) = effective_parent_sid.as_deref()
            && let Some(parent_plane) = self.resolve_inherited_parent_plane(parent_sid)
        {
            inherited_plane_from_parent = true;
            ResolvedPlaneTarget {
                plane: Some(parent_plane),
                source: PlaneRouteSource::SessionBinding,
                matched_workspace: None,
            }
        } else {
            match self.resolve_turn_plane(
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
            }
        };
        let target_plane: Option<ExecutionPlaneSpec> = resolved_target.plane.clone();
        let persist_separated_or_model_plane = (resolved_target.source
            == PlaneRouteSource::HeaderOverride
            && client_mcp_header_enabled(&headers))
            || inline_model_plane_selected;
        let should_persist_session_plane = !inherited_plane_from_parent
            && (resolved_target.source == PlaneRouteSource::SessionBinding
                || persist_separated_or_model_plane);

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
            let synthesized =
                synthesize_full_body_from_transcript(&body, &prior_transcript, zero_prefix_attach);
            if let Some(replay_sid) = superseded_branch
                .as_ref()
                .map(|b| b.session_id.as_str())
                .filter(|s| !s.is_empty())
            {
                self.scrub_replay_body(replay_sid, "failover_replay", synthesized)
            } else {
                synthesized
            }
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
                plane_workspace_dir: self.separated_plane_workspace_dir(target_plane.as_ref()),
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
            let mut session_registered = false;
            let mut user_turn_recorded = false;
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
                    enum SetupErr {
                        Driver(DriverError),
                        MigrateEvents(String),
                    }
                    let sess_setup: Result<(), SetupErr> = async {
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
                                .await
                                .map_err(SetupErr::Driver)?;
                            if active_for_task.aborted_flag.load(Ordering::Acquire) {
                                driver.cancel(&session_id);
                                if let Ok(mut bs) = this.busy_sessions.lock() {
                                    bs.remove(&session_id);
                                }
                                this.discard_session(session_id.clone());
                                return Err(SetupErr::Driver(DriverError::ClientGone));
                            }
                            if let Some(sup_sid) = superseded_branch
                                .as_ref()
                                .map(|b| b.session_id.as_str())
                                .filter(|s| !s.is_empty() && *s != session_id)
                            {
                                let migrate_why = if switched_backend {
                                    "backend-switch"
                                } else {
                                    "same-point-retry"
                                };
                                if let Err(msg) = this.migrate_session_events_or_err(
                                    sup_sid,
                                    &session_id,
                                    migrate_why,
                                ) {
                                    this.release_failed_replacement_session(sup_sid, &session_id);
                                    return Err(SetupErr::MigrateEvents(msg));
                                }
                                if let Some(vault) = this.vault_store() {
                                    vault.migrate_session(sup_sid, &session_id);
                                }
                                this.migrate_session_id_references(sup_sid, &session_id);
                            }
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
                                    if active_for_task.aborted_flag.load(Ordering::Acquire) {
                                        driver.cancel(&loaded_sid);
                                        if let Ok(mut bs) = this.busy_sessions.lock() {
                                            bs.remove(&loaded_sid);
                                        }
                                        mcp_pool.release_live_session(&loaded_sid, "client_gone");
                                        return Err(SetupErr::Driver(DriverError::ClientGone));
                                    }
                                    if loaded_sid != prev_sid {
                                        if let Err(msg) = this.migrate_session_events_or_err(
                                            &prev_sid,
                                            &loaded_sid,
                                            "cold-resume-load",
                                        ) {
                                            this.release_failed_replacement_session(
                                                &prev_sid,
                                                &loaded_sid,
                                            );
                                            return Err(SetupErr::MigrateEvents(msg));
                                        }
                                        session_id = loaded_sid;
                                        if let Some(vault) = this.vault_store() {
                                            vault.migrate_session(&prev_sid, &session_id);
                                        }
                                        this.migrate_session_id_references(&prev_sid, &session_id);
                                    } else {
                                        session_id = loaded_sid;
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
                                    return Err(SetupErr::Driver(DriverError::ClientGone));
                                }
                                Err(_) => {
                                    let rebuild_body = this.scrub_replay_body(
                                        &session_id,
                                        "failover_replay",
                                        synthesize_full_body_from_transcript(
                                            &body,
                                            &prior_transcript,
                                            zero_prefix_attach,
                                        ),
                                    );
                                    let vault_staging = this.stage_session_vault(&session_id);
                                    mcp_pool.release_live_session(&session_id, "resume_rebuild");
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
                                            plane_workspace_dir: this
                                                .separated_plane_workspace_dir(
                                                    target_plane.as_ref(),
                                                ),
                                            ..Default::default()
                                        },
                                        &budgets,
                                    )
                                    .await;
                                    let new_sid = match this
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
                                            return Err(SetupErr::Driver(err));
                                        }
                                    };
                                    if active_for_task.aborted_flag.load(Ordering::Acquire) {
                                        driver.cancel(&new_sid);
                                        if let Ok(mut bs) = this.busy_sessions.lock() {
                                            bs.remove(&new_sid);
                                        }
                                        this.move_staged_session_vault(&vault_staging, &prev_sid);
                                        this.discard_session(new_sid);
                                        return Err(SetupErr::Driver(DriverError::ClientGone));
                                    }
                                    if new_sid != prev_sid {
                                        if let Err(msg) = this.migrate_session_events_or_err(
                                            &prev_sid,
                                            &new_sid,
                                            "cold-resume-rebuild",
                                        ) {
                                            this.move_staged_session_vault(
                                                &vault_staging,
                                                &prev_sid,
                                            );
                                            this.release_failed_replacement_session(
                                                &prev_sid, &new_sid,
                                            );
                                            return Err(SetupErr::MigrateEvents(msg));
                                        }
                                        session_id = new_sid;
                                        if let Some(vault) = this.vault_store() {
                                            vault.migrate_session(&prev_sid, &session_id);
                                        }
                                        this.migrate_session_id_references(&prev_sid, &session_id);
                                    } else {
                                        session_id = new_sid;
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
                                driver
                                    .set_model(&session_id, &m.id)
                                    .await
                                    .map_err(SetupErr::Driver)?;
                            }
                        }
                        Ok(())
                    }
                    .await;

                    if let Err(setup_err) = sess_setup {
                        let e = match setup_err {
                            SetupErr::MigrateEvents(msg) => {
                                let b = active_for_task.inner.lock().unwrap().base_log.clone();
                                finish_turn(&this, &active_for_task);
                                this.finish_migrate_failure(&backend_slot, &sink, &msg, b, t0);
                                return;
                            }
                            SetupErr::Driver(e) => e,
                        };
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
                                    if let Err(msg) = this.adopt_switched_session(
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
                                    ) {
                                        let b =
                                            active_for_task.inner.lock().unwrap().base_log.clone();
                                        finish_turn(&this, &active_for_task);
                                        this.finish_migrate_failure(
                                            &backend_slot,
                                            &sink,
                                            &msg,
                                            b,
                                            t0,
                                        );
                                        return;
                                    }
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
                }

                if !session_registered {
                    session_registered = true;
                    if let Some(parent_sid) = effective_parent_sid.as_deref()
                        && session_id != parent_sid
                    {
                        this.record_subagent_parent(&session_id, parent_sid);
                        if inherited_plane_from_parent
                            && let Some(spec) = active_target_plane.as_ref()
                        {
                            this.record_explicit_session_plane(&session_id, "", spec);
                        }
                    }
                    if let Some(ws) = resolved_workspace.as_deref() {
                        this.book.set_session_workspace(&session_id, ws);
                    }
                    if !user_turn_recorded {
                        user_turn_recorded = true;
                        let user_summary = latest_user_event_summary(&messages, &opening_summary);
                        if !user_summary.trim().is_empty() {
                            let ledger_sid = this
                                .parent_session_for_subagent_internal(&session_id)
                                .filter(|parent| parent != &session_id)
                                .unwrap_or_else(|| session_id.clone());
                            let duplicate_same_point = same_point && !switched_backend && {
                                let latest_seq = this.book.latest_session_seq(&ledger_sid);
                                if latest_seq == 0 {
                                    false
                                } else {
                                    let expected = this.scrub_and_truncate_summary(
                                        &ledger_sid,
                                        "session_event",
                                        &user_summary,
                                    );
                                    this.book
                                        .sync_session_events(
                                            &ledger_sid,
                                            latest_seq.saturating_sub(1),
                                            1,
                                        )
                                        .ok()
                                        .and_then(|batch| batch.events.into_iter().last())
                                        .is_some_and(|ev| {
                                            ev.kind == SessionEventKind::UserTurn
                                                && ev.summary == expected
                                        })
                                }
                            };
                            if !duplicate_same_point {
                                let plane_id = mcp_pool
                                    .session_target_plane(&session_id)
                                    .map(|p| p.id)
                                    .or_else(|| active_target_plane.as_ref().map(|p| p.id.clone()));
                                this.record_session_ledger_event(
                                    &session_id,
                                    SessionEventKind::UserTurn,
                                    plane_id,
                                    None,
                                    &user_summary,
                                    None,
                                );
                            }
                        }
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
                        active_target_plane.as_ref().map(|p| p.id.as_str()),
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
                let vault_for_ctx = this.vault_store();
                let vault_scope_sid = this.effective_vault_session_id(&session_id);
                if let Some((_, written_bytes)) =
                    this.context_store.persist_context_blocks_with_vault(
                        &session_id,
                        blocks_to_persist,
                        &rid,
                        vault_for_ctx.as_deref(),
                        Some(&vault_scope_sid),
                    )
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

                if active_for_task.aborted_flag.load(Ordering::Acquire) {
                    driver.cancel(&session_id);
                    let b = active_for_task.inner.lock().unwrap().base_log.clone();
                    this.discard_failed_turn_session(session_id, &active_for_task);
                    finish_turn(&this, &active_for_task);
                    this.handle_driver_failure(
                        &backend_slot,
                        &sink,
                        &DriverError::ClientGone,
                        b,
                        t0,
                    );
                    return;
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

                    let extra_plane = (!session_id.is_empty())
                        .then(|| mcp_pool.session_target_plane(&session_id))
                        .flatten()
                        .or_else(|| active_target_plane.clone());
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
                            plane_workspace_dir: this
                                .separated_plane_workspace_dir(extra_plane.as_ref()),
                            ..Default::default()
                        },
                        &budgets,
                    )
                    .await;

                    let vault_for_extra = this.vault_store();
                    let vault_scope_sid = this.effective_vault_session_id(&session_id);
                    let _ = this.context_store.persist_context_blocks_with_vault(
                        &session_id,
                        &extra_turn.extracted_blocks,
                        &intr.rid,
                        vault_for_extra.as_deref(),
                        Some(&vault_scope_sid),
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
                                let rebuild_body = this.scrub_replay_body(
                                    &old_sid,
                                    "failover_replay",
                                    synthesize_full_body_from_transcript(
                                        &latest_body,
                                        &prior_transcript,
                                        zero_prefix_attach,
                                    ),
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
                                        plane_workspace_dir: this.separated_plane_workspace_dir(
                                            effective_plane.as_ref(),
                                        ),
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
                                            if active_for_task.aborted_flag.load(Ordering::Acquire)
                                            {
                                                driver.cancel(&new_sid);
                                                if let Ok(mut bs) = this.busy_sessions.lock() {
                                                    bs.remove(&new_sid);
                                                }
                                                this.discard_session(new_sid);
                                                let b = active_for_task
                                                    .inner
                                                    .lock()
                                                    .unwrap()
                                                    .base_log
                                                    .clone();
                                                finish_turn(&this, &active_for_task);
                                                this.handle_driver_failure(
                                                    &backend_slot,
                                                    &cur_sink,
                                                    &DriverError::ClientGone,
                                                    b,
                                                    t0,
                                                );
                                                return;
                                            }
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
                                            if let Err(msg) = this.adopt_switched_session(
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
                                            ) {
                                                let b = active_for_task
                                                    .inner
                                                    .lock()
                                                    .unwrap()
                                                    .base_log
                                                    .clone();
                                                finish_turn(&this, &active_for_task);
                                                this.finish_migrate_failure(
                                                    &backend_slot,
                                                    &cur_sink,
                                                    &msg,
                                                    b,
                                                    t0,
                                                );
                                                return;
                                            }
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
                                    if let Err(msg) = this.adopt_switched_session(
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
                                    ) {
                                        let b =
                                            active_for_task.inner.lock().unwrap().base_log.clone();
                                        finish_turn(&this, &active_for_task);
                                        this.finish_migrate_failure(
                                            &backend_slot,
                                            &sink,
                                            &msg,
                                            b,
                                            t0,
                                        );
                                        return;
                                    }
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

            if !answered && result.stop_reason.as_deref() != Some("end_turn") {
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

            let vault_opt = this.vault_store();
            let vault_scope_sid = this.effective_vault_session_id(&session_id);
            if cur_aborted {
                this.context_store.write_kept_reply_with_vault(
                    &session_id,
                    &text,
                    vault_opt.as_deref(),
                    Some(&vault_scope_sid),
                );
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
            let reply_preview: String = match &vault_opt {
                Some(vault) => vault
                    .scrub_inbound_text(&vault_scope_sid, "session_branch_reply", &text)
                    .chars()
                    .take(8000)
                    .collect(),
                None => text.chars().take(8000).collect(),
            };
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
            let mut merged_transcript =
                merge_transcript_messages(&prior_transcript, &turn_dialogue, zero_prefix_attach);
            if let Some(vault) = &vault_opt {
                for msg in &mut merged_transcript {
                    Self::scrub_transcript_value(vault, &vault_scope_sid, msg);
                }
            }
            let branch_turn_items = latest_turn_items;
            let subagent_parent = effective_parent_sid
                .clone()
                .or_else(|| this.parent_session_for_subagent_internal(&session_id))
                .filter(|parent| parent != &session_id);
            let branch_record = BranchRecord {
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
                client_session_fp: (subagent_parent.is_none() && !saved_client_fp.is_empty())
                    .then_some(saved_client_fp),
                kept: cur_aborted.then_some(true),
                deferred_notices: (!def_notices.is_empty()).then_some(def_notices),
                archived_at: None,
            };
            let should_emit_assistant_event = !cur_aborted && !text.trim().is_empty();
            let assistant_plane_id = should_emit_assistant_event.then(|| {
                mcp_pool
                    .session_target_plane(&session_id)
                    .map(|p| p.id)
                    .or_else(|| active_target_plane.as_ref().map(|p| p.id.clone()))
            });
            let pending_assistant_event = if subagent_parent.is_none()
                && should_emit_assistant_event
            {
                Some(PendingSessionEvent {
                    kind: SessionEventKind::AssistantTurn,
                    plane_id: assistant_plane_id.clone().flatten(),
                    tool_name: None,
                    is_error: None,
                    subagent_session_id: None,
                    summary: this.scrub_and_truncate_summary(&session_id, "session_event", &text),
                    payload: Some(json!({ "rounds": rounds, "tools": tools_count })),
                })
            } else {
                None
            };
            if let Err(err) = this.book.commit_session_turn(
                &session_id,
                SessionTurnCommit {
                    branch: Some(branch_record),
                    parent_session_id: subagent_parent.clone(),
                    transcript: (!merged_transcript.is_empty()).then_some(merged_transcript),
                    workspace: None,
                    event: pending_assistant_event,
                },
            ) {
                this.logger.record(json!({
                    "rid": rid,
                    "how": "session_turn_commit_failed",
                    "status": 500,
                    "session": session_id,
                    "err": err.to_string(),
                }));
            }
            if subagent_parent.is_none()
                && let Some(g_scope) = matched_graft_scope.as_deref()
                && branch
                    .as_ref()
                    .or(superseded_branch.as_ref())
                    .is_some_and(|prev_b| prev_b.session_id != session_id)
            {
                let _ = this.book.bind_client_scope_to_session(g_scope, &session_id);
            }
            if subagent_parent.is_some() && should_emit_assistant_event {
                this.record_session_ledger_event(
                    &session_id,
                    SessionEventKind::AssistantTurn,
                    assistant_plane_id.flatten(),
                    None,
                    &text,
                    Some(json!({ "rounds": rounds, "tools": tools_count })),
                );
            }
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
            if !answered {
                b_log.insert("silent".into(), json!(true));
            }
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
            let model_label = rate_limit_model_label(model);
            let quota_msg = if model_label.is_empty() {
                format!("upstream quota/rate limit: {message}")
            } else {
                format!("upstream quota/rate limit ({model_label}): {message}")
            };
            s.finish_error(
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limit_error",
                &quota_msg,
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

    pub fn force_shutdown(&self) {
        self.force_shutdown.store(true, Ordering::Release);
    }

    async fn drain_turns_to_safe_point(&self) -> (u128, usize, bool) {
        const POLL: Duration = Duration::from_millis(100);
        let started = tokio::time::Instant::now();
        let deadline = started + Duration::from_millis(self.cfg.shutdown_drain_ms);
        loop {
            let snapshot: Vec<Arc<ActiveTurn>> = self
                .active_turns
                .lock()
                .map(|g| g.values().cloned().collect())
                .unwrap_or_default();
            let busy = snapshot
                .iter()
                .filter(|t| {
                    let i = t.inner.lock().unwrap();
                    !(i.finished
                        || i.aborted
                        || i.superseded
                        || i.mcp_orphaned
                        || !i.sent
                        || i.suspended.is_some())
                })
                .count();
            if busy == 0 {
                return (started.elapsed().as_millis(), 0, false);
            }
            if self.force_shutdown.load(Ordering::Acquire)
                || tokio::time::Instant::now() >= deadline
            {
                return (started.elapsed().as_millis(), busy, true);
            }
            tokio::time::sleep(POLL).await;
        }
    }

    pub async fn shutdown(&self, signal_name: &str) {
        if self.shutting_down.swap(true, Ordering::AcqRel) {
            return;
        }
        let (drain_ms, drain_busy, drain_timed_out) = self.drain_turns_to_safe_point().await;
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
                    let subagent_parent = self
                        .parent_session_for_subagent_internal(&inner.session_id)
                        .filter(|parent| parent != &inner.session_id);
                    if let Some(bsid) = &inner.branch_session_id
                        && bsid != &inner.session_id
                    {
                        self.context_store.delete_kept_reply(bsid);
                        self.book.drop_session(bsid);
                    }
                    let branch_record = BranchRecord {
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
                        client_session_fp: (subagent_parent.is_none()
                            && !inner.client_session_fp.is_empty())
                        .then(|| inner.client_session_fp.clone()),
                        kept: None,
                        deferred_notices: (!inner.deferred_notices.is_empty())
                            .then(|| inner.deferred_notices.clone()),
                        archived_at: None,
                    };
                    match subagent_parent.as_deref() {
                        Some(parent_sid) => self.book.put_subagent(branch_record, parent_sid),
                        None => self.book.put(branch_record),
                    }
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
            "drain_ms": drain_ms,
            "drain_busy": drain_busy,
            "drain_timed_out": drain_timed_out,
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
    fn ledger_parent_session(&self, session_id: &str) -> Option<String> {
        self.parent_session_for_subagent_internal(session_id)
    }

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

    fn session_execution_phase(&self, session_id: &str) -> SessionExecutionPhase {
        let mut phase = self.direct_session_execution_phase(session_id);
        if phase == SessionExecutionPhase::ExecutingRemote {
            return phase;
        }
        let mut children: Vec<String> = self
            .subagent_parents
            .lock()
            .ok()
            .map(|map| {
                map.iter()
                    .filter(|(_, parent)| parent.as_str() == session_id)
                    .map(|(child, _)| child.clone())
                    .collect()
            })
            .unwrap_or_default();
        children.sort();
        for child_sid in children {
            match self.direct_session_execution_phase(&child_sid) {
                SessionExecutionPhase::ExecutingRemote => {
                    return SessionExecutionPhase::ExecutingRemote;
                }
                SessionExecutionPhase::WaitingClient if phase == SessionExecutionPhase::Idle => {
                    phase = SessionExecutionPhase::WaitingClient;
                }
                SessionExecutionPhase::Reasoning if phase == SessionExecutionPhase::Idle => {
                    phase = SessionExecutionPhase::Reasoning;
                }
                _ => {}
            }
        }
        phase
    }

    fn session_active_calls(&self, session_id: &str) -> Vec<String> {
        let mut targets = vec![session_id.to_string()];
        let mut children: Vec<String> = self
            .subagent_parents
            .lock()
            .ok()
            .map(|map| {
                map.iter()
                    .filter(|(_, parent)| parent.as_str() == session_id)
                    .map(|(child, _)| child.clone())
                    .collect()
            })
            .unwrap_or_default();
        children.sort();
        targets.extend(children);
        let mut out: Vec<String> = Vec::new();
        for sid in targets {
            let turn_opt = self
                .active_turns
                .lock()
                .ok()
                .and_then(|turns| turns.get(&sid).cloned());
            if let Some(turn) = turn_opt
                && let Ok(inner) = turn.inner.lock()
            {
                if let Some(susp) = &inner.suspended {
                    for call in &susp.calls {
                        if !out.iter().any(|existing| existing == &call.name) {
                            out.push(call.name.clone());
                        }
                    }
                }
                for call in &inner.pending {
                    if !out.iter().any(|existing| existing == &call.name) {
                        out.push(call.name.clone());
                    }
                }
            }
            for tool in self.session_remote_active_calls(&sid) {
                if !out.iter().any(|existing| existing == &tool) {
                    out.push(tool);
                }
            }
        }
        out
    }

    fn parent_session_for_subagent(&self, session_id: &str) -> Option<String> {
        self.parent_session_for_subagent_internal(session_id)
    }

    fn activate_session(&self, session_id: &str) -> Result<SessionActivationOutcome, String> {
        self.activate_session(session_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_WAIT_TIMEOUT: Duration = Duration::from_secs(2);
    const TEST_CHAT_TIMEOUT: Duration = Duration::from_secs(2);

    fn test_http_client() -> reqwest::Client {
        reqwest::Client::builder()
            .timeout(TEST_WAIT_TIMEOUT)
            .build()
            .expect("build test http client")
    }

    async fn recv_timed<T>(rx: &mut mpsc::UnboundedReceiver<T>, label: &str) -> Option<T> {
        tokio::time::timeout(TEST_WAIT_TIMEOUT, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("timed out waiting on {label}"))
    }

    async fn await_timed<F: std::future::Future>(fut: F, label: &str) -> F::Output {
        tokio::time::timeout(TEST_WAIT_TIMEOUT, fut)
            .await
            .unwrap_or_else(|_| panic!("timed out waiting on {label}"))
    }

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
        let HttpOutcome::Sse { mut rx } = await_timed(head_rx, "head_rx").await.expect("head_rx")
        else {
            panic!("expected SSE");
        };
        let first = recv_timed(&mut rx, "first chunk")
            .await
            .expect("first chunk");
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
            let HttpOutcome::Sse { mut rx } =
                await_timed(head_rx, "head_rx").await.expect("head_rx")
            else {
                panic!("expected SSE");
            };
            let mut out = String::new();
            while let Some(c) = recv_timed(&mut rx, "error frame").await {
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
        tokio::time::timeout(TEST_CHAT_TIMEOUT, async {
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
        })
        .await
        .expect("send_chat timed out")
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
        tokio::time::timeout(TEST_CHAT_TIMEOUT, async {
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
        })
        .await
        .expect("wo_03_2_send_chat_with_body timed out")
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
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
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
        assert_eq!(recv_timed(&mut started_rx, "started_rx 1").await, Some(1));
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
        assert_eq!(recv_timed(&mut started_rx, "started_rx 2").await, Some(2));
        client_abort.abort();
        let _ = tokio::time::timeout(Duration::from_secs(2), turn2)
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
        assert_eq!(recv_timed(&mut started_rx, "started_rx 3").await, Some(3));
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
        await_timed(probe.started.notified(), "handshake probe started").await;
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
        let (list_status, list_body) = await_timed(
            mcp_pool.handle_mcp_request(&token, json!({"method": "tools/list"})),
            "handshake tools/list",
        )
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
        let (status, body, resp_headers) = await_timed(pending, "handshake join")
            .await
            .expect("handshake join");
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
        assert_eq!(recv_timed(&mut started_rx, "started_rx 1").await, Some(1));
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
        assert_eq!(recv_timed(&mut started_rx, "started_rx 2").await, Some(2));
        let turn = {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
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
        let (suspend_status, _, _) = tokio::time::timeout(Duration::from_secs(2), turn2)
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
        assert_eq!(recv_timed(&mut started_rx, "started_rx 3").await, Some(3));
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
        assert_eq!(recv_timed(&mut started_rx, "started_rx 1").await, Some(1));

        let turn = {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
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

        let (susp_status, _, _) = tokio::time::timeout(Duration::from_secs(2), round0)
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
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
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
        assert_eq!(recv_timed(&mut started_rx, "started_rx 1").await, Some(1));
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
        assert_eq!(recv_timed(&mut started_rx, "started_rx 2").await, Some(2));
        let turn = spatiotemporal_03_4_wait_active_turn(&engine, session_id).await;
        let (parked, parked_rx) = ParkedMcpCall::new(
            Some("req-activate-1".to_string()),
            "AskUserQuestion".to_string(),
            json!({"question": "continue?"}),
        );
        turn.inner.lock().unwrap().pending.push(parked);
        engine.suspend_turn(&turn);
        let (suspend_status, _, _) = tokio::time::timeout(Duration::from_secs(2), turn2)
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
        let parked_resp = tokio::time::timeout(Duration::from_secs(2), parked_rx)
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
            &format!("<{}-{}/>\n继续任务", "molten", "activate"),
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
        assert_eq!(recv_timed(&mut started_rx, "started_rx 1").await, Some(1));
        let turn = spatiotemporal_03_4_wait_active_turn(&engine, "sess-active-only").await;
        let (parked, parked_rx) = ParkedMcpCall::new(
            Some("req-active-only".to_string()),
            "AskUserQuestion".to_string(),
            json!({"question": "blocked?"}),
        );
        turn.inner.lock().unwrap().pending.push(parked);
        engine.suspend_turn(&turn);
        let (status, _, _) = tokio::time::timeout(Duration::from_secs(2), run)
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
        let parked_resp = tokio::time::timeout(Duration::from_secs(2), parked_rx)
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
        assert_eq!(recv_timed(&mut started_rx, "started_rx 1").await, Some(1));
        let _turn = spatiotemporal_03_4_wait_active_turn(&engine, "sess-inflight").await;
        let outcome =
            <TurnEngine as SessionRuntimeInspector>::activate_session(&engine, "sess-inflight")
                .expect("activate in-flight");
        assert_eq!(outcome.session_id, "sess-inflight");
        assert!(outcome.activated);
        assert!(outcome.preempted_in_flight);
        assert_eq!(outcome.cleared_pending_suspend, 0);
        let _ = tokio::time::timeout(Duration::from_secs(2), run)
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
        assert_eq!(recv_timed(&mut started_rx, "started_rx 1").await, Some(1));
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
        assert_eq!(recv_timed(&mut started_rx, "started_rx 2").await, Some(2));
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

        let (status_a, body_a, _) = tokio::time::timeout(Duration::from_secs(2), run_a)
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
        match await_timed(head_rx, "prehead outcome")
            .await
            .expect("prehead outcome")
        {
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
            let HttpOutcome::Sse { mut rx } = await_timed(sse_head_rx, "sse outcome")
                .await
                .expect("sse outcome")
            else {
                panic!("expected SSE stream for {protocol:?}");
            };
            sse_sink.lock().unwrap().send_preempted_conflict();
            let mut combined = String::new();
            while let Some(chunk) = recv_timed(&mut rx, "preempted sse chunk").await {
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

    #[tokio::test]
    async fn wo_03_4_grafted_scope_attaches_and_replays_history_on_cold_load() {
        let (driver1, mut started1) = ScriptedDriver::new(&["sess-graft-src"], 0, false);
        let (tmp, engine1, _pool1) = make_wo_03_2_engine(MoltenConfig::default(), driver1);
        let dir = tmp.path().to_path_buf();

        let (s1, b1, _) = wo_03_2_send_chat_with_body(
            &engine1,
            BTreeMap::new(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "origin-secret-anchor"}]
            }),
            ClientAbort::new(),
            "rid-graft-seed",
        )
        .await;
        assert_eq!(s1, StatusCode::OK, "b1={b1}");
        assert_eq!(recv_timed(&mut started1, "started1 1").await, Some(1));

        // Persist scope graft on control endpoint B pointing to sess-graft-src.
        engine1
            .book
            .bind_client_scope_to_session("client-b-scope", "sess-graft-src")
            .expect("bind graft");

        // Build cold engine sharing the same persisted state directory.
        let (driver2, mut started2) = ScriptedDriver::new(&["sess-graft-rebuilt"], 0, true);
        let mut cfg = MoltenConfig {
            min_interval_ms: 0,
            jitter_ms: 0,
            ..Default::default()
        };
        cfg.acp.mcp_ready_wait_ms = Some(0);
        cfg.acp.mcp_ready_retries = 0;
        let logger = Arc::new(RequestLogger::new(&dir));
        let book = Arc::new(BranchBook::new(&dir));
        let task_ledger = Arc::new(TaskLedger::new(&dir));
        let context_store = Arc::new(ContextStore::new(&dir, None, None, None));
        let trace_recorder = Arc::new(TraceRecorder::from_acp_config(&cfg.acp, &dir));
        let mcp_pool2 = McpPoolManager::new(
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
        mcp_pool2.set_port(18080);
        mcp_pool2.set_execution_fabric(Arc::new(ExecutionFabricRegistry::new()));
        let slot2 = BackendSlot::from_named_driver(
            "acp",
            &cfg,
            &dir,
            driver2.clone(),
            true,
            Vec::new(),
            None,
            None,
        );
        slot2.set_models(vec![ModelEntry {
            id: "mock-model".to_string(),
            name: "Mock Model".to_string(),
        }]);
        let engine2 = TurnEngine::new_with_slots(
            cfg,
            dir.clone(),
            vec![slot2],
            None,
            book,
            task_ledger,
            context_store,
            Some(mcp_pool2),
            trace_recorder,
            logger,
        );
        engine2.set_plane_bindings(Arc::new(SessionPlaneBindings::new(&dir)));

        // Busy grafted target returns 409 session_busy instead of silently forking.
        engine2
            .busy_sessions
            .lock()
            .unwrap()
            .insert("sess-graft-src".to_string());
        let mut busy_headers = BTreeMap::new();
        busy_headers.insert(
            MOLTEN_CLIENT_SCOPE_HEADER.to_string(),
            "client-b-scope".to_string(),
        );
        let (busy_status, busy_body, _) = wo_03_2_send_chat_with_body(
            &engine2,
            busy_headers.clone(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "resume-while-busy"}]
            }),
            ClientAbort::new(),
            "rid-graft-busy",
        )
        .await;
        assert_eq!(busy_status, StatusCode::CONFLICT, "body={busy_body}");
        assert_eq!(busy_body["error"]["code"], json!("session_busy"));
        engine2
            .busy_sessions
            .lock()
            .unwrap()
            .remove("sess-graft-src");

        // Once free, client B's zero-prefix message attaches to sess-graft-src and replays history.
        let (s2, b2, h2) = wo_03_2_send_chat_with_body(
            &engine2,
            busy_headers,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "resume-from-b"}]
            }),
            ClientAbort::new(),
            "rid-graft-resume",
        )
        .await;
        assert_eq!(s2, StatusCode::OK, "b2={b2}");
        assert_eq!(recv_timed(&mut started2, "started2 1").await, Some(1));
        assert_eq!(
            test_header(&h2, MOLTEN_SESSION_HEADER),
            Some("sess-graft-rebuilt")
        );
        assert_eq!(
            *driver2.load_session_calls.lock().unwrap(),
            vec!["sess-graft-src".to_string()]
        );
        let replayed_prompt = driver2.prompt_texts.lock().unwrap()[0].clone();
        assert!(
            replayed_prompt.contains("origin-secret-anchor"),
            "missing prior transcript in cold replay: {replayed_prompt}"
        );
        assert!(
            replayed_prompt.contains("resume-from-b"),
            "missing new message in cold replay: {replayed_prompt}"
        );
        assert_eq!(
            engine2
                .book
                .grafted_session_for_scope("client-b-scope")
                .map(|r| r.session_id),
            Some("sess-graft-rebuilt".to_string())
        );
    }

    #[tokio::test]
    async fn wo_03_4_grafted_scope_via_client_session_fp_respects_longer_child_branch() {
        let (driver, mut started) = ScriptedDriver::new(
            &["sess-fp-src", "sess-fp-longer", "sess-fp-rebuilt"],
            0,
            true,
        );
        let (_tmp, engine, _pool) = make_wo_03_2_engine(MoltenConfig::default(), driver.clone());

        // Seed shorter target session.
        let (s1, _, _) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "grafted-origin-text"}]
            }),
            ClientAbort::new(),
            "rid-fp-seed",
        )
        .await;
        assert_eq!(s1, StatusCode::OK);
        assert_eq!(recv_timed(&mut started, "started 1").await, Some(1));

        // Seed an independent longer exact-match branch (> items and turn_items > 1).
        let longer_u1 = json!({"role": "user", "content": "longer-branch-u1"});
        let longer_a1 = json!({"role": "assistant", "content": "longer-branch-a1"});
        let longer_u2 = json!({"role": "user", "content": "longer-branch-u2"});
        let mut longer_headers = BTreeMap::new();
        longer_headers.insert("x-session-id".to_string(), "mobile-b-id".to_string());
        let (sl, _, _) = wo_03_2_send_chat_with_body(
            &engine,
            longer_headers.clone(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [longer_u1.clone(), longer_a1.clone(), longer_u2.clone()]
            }),
            ClientAbort::new(),
            "rid-fp-longer",
        )
        .await;
        assert_eq!(sl, StatusCode::OK);
        assert_eq!(recv_timed(&mut started, "started 2").await, Some(2));
        driver.fail_load_session.store(false, Ordering::Release);

        // Bind graft by client_session_fp.
        let fp = text_fp("mobile-b-id");
        engine
            .book
            .bind_client_scope_to_session(&fp, "sess-fp-src")
            .expect("bind fp graft");

        // EB-05: explicit graft fp -> sess-fp-src monotonically overrides longer exact branch.
        let (sc, _, hc) = wo_03_2_send_chat_with_body(
            &engine,
            longer_headers.clone(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [
                    longer_u1,
                    longer_a1,
                    longer_u2,
                    {"role": "assistant", "content": "reply-2"},
                    {"role": "user", "content": "longer-branch-u3"}
                ]
            }),
            ClientAbort::new(),
            "rid-fp-longer-cont",
        )
        .await;
        assert_eq!(sc, StatusCode::OK);
        assert_eq!(recv_timed(&mut started, "started 3").await, Some(3));
        assert_eq!(test_header(&hc, MOLTEN_SESSION_HEADER), Some("sess-fp-src"));

        // A fresh zero-prefix request from mobile-b-id attaches to grafted sess-fp-src.
        let (sg, _, hg) = wo_03_2_send_chat_with_body(
            &engine,
            longer_headers,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "fresh-window-takeover"}]
            }),
            ClientAbort::new(),
            "rid-fp-graft-hit",
        )
        .await;
        assert_eq!(sg, StatusCode::OK);
        assert_eq!(recv_timed(&mut started, "started 4").await, Some(4));
        assert_eq!(test_header(&hg, MOLTEN_SESSION_HEADER), Some("sess-fp-src"));

        // A window with a different x-session-id remains strictly isolated.
        let mut other_headers = BTreeMap::new();
        other_headers.insert("x-session-id".to_string(), "other-device-id".to_string());
        let (so, _, ho) = wo_03_2_send_chat_with_body(
            &engine,
            other_headers,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "other-window-open"}]
            }),
            ClientAbort::new(),
            "rid-fp-other-window",
        )
        .await;
        assert_eq!(so, StatusCode::OK);
        assert_eq!(recv_timed(&mut started, "started 5").await, Some(5));
        assert_eq!(
            test_header(&ho, MOLTEN_SESSION_HEADER),
            Some("sess-fp-rebuilt")
        );
    }

    #[tokio::test]
    async fn wo_03_4_concurrent_subagents_detach_from_parent_inherit_plane_and_aggregate_ledger() {
        let mut plane_c = plane_spec("plane_c").with_client_mcp(true);
        plane_c
            .params
            .insert("cwd".to_string(), json!("/remote/plane-c/ws"));
        let mut cfg = MoltenConfig {
            execution_planes: vec![plane_spec("local"), plane_c],
            ..Default::default()
        };
        cfg.features.multi_plane = true;
        let (driver, mut started_rx) =
            ScriptedDriver::new(&["sess-parent", "sess-sub-1", "sess-sub-2"], 2, false);
        let (_tmp, engine, mcp_pool) = make_wo_03_2_engine(cfg, driver.clone());
        let fabric = mcp_pool.execution_fabric().expect("fabric");
        fabric
            .upsert_endpoint(molten_core::planes::PlaneEndpointSpec {
                plane_id: "plane_c".to_string(),
                mcp_url: "http://127.0.0.1:9/mcp?cwd=/remote/plane-c/ws".to_string(),
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: None,
            })
            .expect("upsert plane_c endpoint");

        let mut parent_headers = BTreeMap::new();
        parent_headers.insert(MOLTEN_PLANES_HEADER.to_string(), "plane_c".to_string());
        parent_headers.insert(MOLTEN_CLIENT_MCP_HEADER.to_string(), "true".to_string());
        parent_headers.insert(
            MOLTEN_WORKSPACE_HEADER.to_string(),
            "/local/client/repo".to_string(),
        );
        let seed_msg = json!({"role": "user", "content": "init parent session"});
        let (seed_s, seed_b, _) = wo_03_2_send_chat_with_body(
            &engine,
            parent_headers.clone(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [seed_msg.clone()]
            }),
            ClientAbort::new(),
            "rid-parent-seed",
        )
        .await;
        assert_eq!(seed_s, StatusCode::OK, "seed={seed_b}");
        assert_eq!(recv_timed(&mut started_rx, "started_rx 1").await, Some(1));

        let parent_run = {
            let engine = engine.clone();
            tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine,
                    parent_headers,
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [
                            seed_msg,
                            {"role": "assistant", "content": "reply-1"},
                            {"role": "user", "content": "spawn two subagents"}
                        ]
                    }),
                    ClientAbort::new(),
                    "rid-parent-2",
                )
                .await
            })
        };
        assert_eq!(recv_timed(&mut started_rx, "started_rx 2").await, Some(2));
        let parent_turn = spatiotemporal_03_4_wait_active_turn(&engine, "sess-parent").await;
        assert_eq!(
            engine.session_execution_phase("sess-parent"),
            SessionExecutionPhase::Reasoning
        );
        let (parked, _parked_rx) = ParkedMcpCall::new(
            Some("req-sub-container".to_string()),
            "mcp__local__Agent".to_string(),
            json!({"prompt": "work in parallel"}),
        );
        parent_turn.inner.lock().unwrap().pending.push(parked);
        engine.suspend_turn(&parent_turn);
        let (ps, _, ph) = tokio::time::timeout(Duration::from_secs(2), parent_run)
            .await
            .expect("parent suspend timeout")
            .expect("parent join");
        assert_eq!(ps, StatusCode::OK);
        assert_eq!(
            test_header(&ph, MOLTEN_EXECUTION_PLANE_HEADER),
            Some("plane_c")
        );
        assert_eq!(
            engine.session_execution_phase("sess-parent"),
            SessionExecutionPhase::WaitingClient
        );
        assert_eq!(
            engine.session_active_calls("sess-parent"),
            vec!["mcp__local__Agent".to_string()]
        );

        // Two concurrent subagent requests targeting /s/latest and /s/sess-parent must NOT hit 429/409.
        let mut h_sub1 = BTreeMap::new();
        h_sub1.insert(MOLTEN_SESSION_HEADER.to_string(), "latest".to_string());
        let mut h_sub2 = BTreeMap::new();
        h_sub2.insert(MOLTEN_SESSION_HEADER.to_string(), "sess-parent".to_string());
        let e1 = engine.clone();
        let e2 = engine.clone();
        let (r1, r2) = tokio::join!(
            wo_03_2_send_chat_with_body(
                &e1,
                h_sub1,
                json!({
                    "model": "mock-model",
                    "stream": false,
                    "messages": [{"role": "user", "content": "subagent task alpha"}]
                }),
                ClientAbort::new(),
                "rid-sub-1",
            ),
            wo_03_2_send_chat_with_body(
                &e2,
                h_sub2,
                json!({
                    "model": "mock-model",
                    "stream": false,
                    "messages": [{"role": "user", "content": "subagent task beta"}]
                }),
                ClientAbort::new(),
                "rid-sub-2",
            ),
        );
        assert_eq!(r1.0, StatusCode::OK, "sub1 body={}", r1.1);
        assert_eq!(r2.0, StatusCode::OK, "sub2 body={}", r2.1);
        let child1 = test_header(&r1.2, MOLTEN_SESSION_HEADER)
            .expect("child1 sid")
            .to_string();
        let child2 = test_header(&r2.2, MOLTEN_SESSION_HEADER)
            .expect("child2 sid")
            .to_string();
        assert_ne!(child1, "sess-parent");
        assert_ne!(child2, "sess-parent");
        assert_ne!(child1, child2);
        assert_eq!(
            test_header(&r1.2, MOLTEN_EXECUTION_PLANE_HEADER),
            Some("plane_c")
        );
        assert_eq!(
            test_header(&r2.2, MOLTEN_EXECUTION_PLANE_HEADER),
            Some("plane_c")
        );
        assert_eq!(
            mcp_pool.session_target_plane(&child1).map(|p| p.id),
            Some("plane_c".to_string())
        );
        assert_eq!(
            mcp_pool.session_target_plane(&child2).map(|p| p.id),
            Some("plane_c".to_string())
        );
        assert_eq!(
            engine.parent_session_for_subagent(&child1),
            Some("sess-parent".to_string())
        );
        assert_eq!(
            engine.parent_session_for_subagent(&child2),
            Some("sess-parent".to_string())
        );

        // Parent suspended turn remains untouched and visible.
        assert_eq!(
            engine.session_execution_phase("sess-parent"),
            SessionExecutionPhase::WaitingClient
        );
        assert_eq!(
            engine.session_active_calls("sess-parent"),
            vec!["mcp__local__Agent".to_string()]
        );

        // Parent first turn and both subagent turns received the separated plane workspace directory.
        let prompts = driver.prompt_texts.lock().unwrap().clone();
        assert_eq!(prompts.len(), 4);
        for idx in [0, 2, 3] {
            let p = &prompts[idx];
            assert!(
                p.contains("Downstream harness working directory: /remote/plane-c/ws"),
                "expected plane_c workspace dir in prompt[{idx}]: {p}"
            );
        }

        // Subagent events are aggregated into parent's monotonic seq ledger.
        let batch = engine
            .book
            .sync_session_events("sess-parent", 0, 50)
            .expect("sync parent ledger");
        assert!(
            batch
                .events
                .iter()
                .any(|e| e.kind == SessionEventKind::UserTurn
                    && e.subagent_session_id.as_deref() == Some(child1.as_str())),
            "missing child1 UserTurn in parent ledger: {:?}",
            batch.events
        );
        assert!(
            batch
                .events
                .iter()
                .any(|e| e.kind == SessionEventKind::AssistantTurn
                    && e.subagent_session_id.as_deref() == Some(child2.as_str())),
            "missing child2 AssistantTurn in parent ledger: {:?}",
            batch.events
        );
        for w in batch.events.windows(2) {
            assert!(w[0].seq < w[1].seq, "seqs must strictly increase");
        }

        engine.delete_session_runtime("sess-parent");
        assert_eq!(engine.parent_session_for_subagent(&child1), None);
        assert_eq!(engine.parent_session_for_subagent(&child2), None);
    }

    #[tokio::test]
    async fn wo_03_4_clean_v1_subagent_inherits_suspended_parent_plane_and_fabric_workspace() {
        let mut plane_c = plane_spec("plane_c").with_client_mcp(true);
        plane_c
            .params
            .insert("cwd".to_string(), json!("/stale/params/cwd"));
        let mut cfg = MoltenConfig {
            execution_planes: vec![plane_spec("local"), plane_c],
            default_plane: Some("local".to_string()),
            ..Default::default()
        };
        cfg.features.multi_plane = true;
        let (driver, mut started_rx) =
            ScriptedDriver::new(&["sess-clean-parent", "sess-clean-sub"], 1, false);
        let (_tmp, engine, mcp_pool) = make_wo_03_2_engine(cfg, driver.clone());
        let fabric = mcp_pool.execution_fabric().expect("fabric");
        fabric
            .upsert_endpoint(molten_core::planes::PlaneEndpointSpec {
                plane_id: "plane_c".to_string(),
                mcp_url: "http://127.0.0.1:9/mcp?cwd=/remote/fabric-c-ws".to_string(),
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: None,
            })
            .expect("upsert plane_c");

        let mut parent_headers = BTreeMap::new();
        parent_headers.insert(MOLTEN_PLANES_HEADER.to_string(), "plane_c".to_string());
        parent_headers.insert(MOLTEN_CLIENT_MCP_HEADER.to_string(), "true".to_string());
        let parent_run = {
            let engine = engine.clone();
            tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine,
                    parent_headers,
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [
                            {"role": "user", "content": "parent task\n<environment>\nworkspace: /client/local/ws\n</environment>"}
                        ]
                    }),
                    ClientAbort::new(),
                    "rid-clean-parent",
                )
                .await
            })
        };
        assert_eq!(recv_timed(&mut started_rx, "started_rx 1").await, Some(1));
        let parent_turn = spatiotemporal_03_4_wait_active_turn(&engine, "sess-clean-parent").await;
        let (parked, _rx) = ParkedMcpCall::new(
            Some("req-task".to_string()),
            "Task".to_string(),
            json!({"description": "run child"}),
        );
        parent_turn.inner.lock().unwrap().pending.push(parked);
        engine.suspend_turn(&parent_turn);
        let _ = tokio::time::timeout(Duration::from_secs(2), parent_run)
            .await
            .expect("parent timeout")
            .expect("parent join");

        // Clean /v1 request with no explicit session or plane header inherits plane_c over default local.
        let (cs, cb, ch) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [
                    {"role": "user", "content": "child task via clean v1\n<environment>\nworkspace: /client/local/ws\n</environment>"}
                ]
            }),
            ClientAbort::new(),
            "rid-clean-sub",
        )
        .await;
        assert_eq!(cs, StatusCode::OK, "cb={cb}");
        let child_sid = test_header(&ch, MOLTEN_SESSION_HEADER)
            .expect("child sid")
            .to_string();
        assert_eq!(child_sid, "sess-clean-sub");
        assert_eq!(
            test_header(&ch, MOLTEN_EXECUTION_PLANE_HEADER),
            Some("plane_c")
        );
        assert_eq!(
            engine.parent_session_for_subagent(&child_sid),
            Some("sess-clean-parent".to_string())
        );

        let child_prompt = driver.prompt_texts.lock().unwrap()[1].clone();
        assert!(
            child_prompt.contains("Downstream harness working directory: /remote/fabric-c-ws"),
            "fabric workspace_root must take precedence over params cwd: {child_prompt}"
        );
    }

    struct SecretReplyDriver {
        session_id: String,
        started_tx: mpsc::UnboundedSender<usize>,
        calls: AtomicUsize,
        gate: tokio::sync::Notify,
        reply: String,
    }

    impl ReasoningDriver for SecretReplyDriver {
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
            let sid = self.session_id.clone();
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
            let idx = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            let _ = self.started_tx.send(idx);
            let reply = self.reply.clone();
            Box::pin(async move {
                self.gate.notified().await;
                Ok(PromptOutcome {
                    response: reply,
                    stop_reason: Some("end_turn".to_string()),
                    usage: None,
                    image_direct_supported: None,
                })
            })
        }
        fn cancel(&self, _session_id: &str) {
            self.gate.notify_waiters();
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
        fn shutdown<'life0, 'async_trait>(
            &'life0 self,
        ) -> Pin<Box<dyn Future<Output = ()> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {})
        }
        fn uses_per_session_mcp_pool(&self) -> bool {
            true
        }
    }

    #[tokio::test]
    async fn completed_turn_with_empty_reply_returns_200_not_502() {
        let (started_tx, mut started_rx) = mpsc::unbounded_channel();
        let driver = Arc::new(SecretReplyDriver {
            session_id: "sess-silent-1".to_string(),
            started_tx,
            calls: AtomicUsize::new(0),
            gate: tokio::sync::Notify::new(),
            reply: String::new(),
        });
        let (_tmp, engine, _pool) = make_wo_03_2_engine(MoltenConfig::default(), driver.clone());
        let run = {
            let engine = engine.clone();
            tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine,
                    BTreeMap::new(),
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [{ "role": "user", "content": "stay silent" }]
                    }),
                    ClientAbort::new(),
                    "rid-silent-1",
                )
                .await
            })
        };
        assert_eq!(recv_timed(&mut started_rx, "started_rx").await, Some(1));
        driver.gate.notify_one();
        let (status, body, _) = tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .expect("silent turn response timeout")
            .expect("join");
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["choices"][0]["message"]["content"], json!(""));
        assert_eq!(body["choices"][0]["finish_reason"], json!("stop"));
    }

    #[tokio::test]
    async fn wo_03_4_ledger_vault_redaction_monotonic_seq_and_execution_phase_transitions() {
        let secret = "sk-1234567890abcdef1234567890abcdef";
        let long_reply = format!("assistant answer {secret} {}", "x".repeat(320));
        let (started_tx, mut started_rx) = mpsc::unbounded_channel();
        let driver = Arc::new(SecretReplyDriver {
            session_id: "sess-ledger-1".to_string(),
            started_tx,
            calls: AtomicUsize::new(0),
            gate: tokio::sync::Notify::new(),
            reply: long_reply,
        });
        let (_tmp, engine, _pool) = make_wo_03_2_engine(MoltenConfig::default(), driver.clone());
        let vault = Arc::new(SessionVaultStore::new());
        engine.set_vault_store(vault.clone());

        assert_eq!(
            engine.session_execution_phase("sess-ledger-1"),
            SessionExecutionPhase::Idle
        );

        let user_msg = json!({
            "role": "user",
            "content": format!("check api key {secret}")
        });
        let run1 = {
            let engine = engine.clone();
            let user_msg = user_msg.clone();
            tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine,
                    BTreeMap::new(),
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [user_msg]
                    }),
                    ClientAbort::new(),
                    "rid-ledger-1",
                )
                .await
            })
        };
        assert_eq!(recv_timed(&mut started_rx, "started_rx 1").await, Some(1));
        let turn = spatiotemporal_03_4_wait_active_turn(&engine, "sess-ledger-1").await;
        assert_eq!(
            engine.session_execution_phase("sess-ledger-1"),
            SessionExecutionPhase::Reasoning
        );

        // Suspend a Read tool call -> WaitingClient + active_calls=["Read"].
        let (parked, parked_rx) = ParkedMcpCall::new(
            Some("req-read-1".to_string()),
            "Read".to_string(),
            json!({"file_path": "/tmp/demo.txt"}),
        );
        let call_openai_id = parked.openai_id.clone();
        turn.inner.lock().unwrap().pending.push(parked);
        engine.suspend_turn(&turn);
        let (s1, _, _) = tokio::time::timeout(Duration::from_secs(2), run1)
            .await
            .expect("suspend response timeout")
            .expect("run1 join");
        assert_eq!(s1, StatusCode::OK);
        assert_eq!(
            engine.session_execution_phase("sess-ledger-1"),
            SessionExecutionPhase::WaitingClient
        );
        assert_eq!(
            engine.session_active_calls("sess-ledger-1"),
            vec!["Read".to_string()]
        );

        // Resume with tool result (must NOT emit duplicate UserTurn) and finish AssistantTurn.
        let run2 = {
            let engine = engine.clone();
            tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine,
                    BTreeMap::new(),
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [
                            user_msg,
                            {
                                "role": "assistant",
                                "content": Value::Null,
                                "tool_calls": [{
                                    "id": call_openai_id,
                                    "type": "function",
                                    "function": {"name": "Read", "arguments": "{\"file_path\":\"/tmp/demo.txt\"}"}
                                }]
                            },
                            {
                                "role": "tool",
                                "tool_call_id": call_openai_id,
                                "content": "file body"
                            }
                        ]
                    }),
                    ClientAbort::new(),
                    "rid-ledger-resume",
                )
                .await
            })
        };
        let resp = tokio::time::timeout(Duration::from_secs(2), parked_rx)
            .await
            .expect("parked answer timeout")
            .expect("parked rx");
        assert!(!resp.is_error);
        driver.gate.notify_waiters();
        let (s2, b2, _) = tokio::time::timeout(Duration::from_secs(2), run2)
            .await
            .expect("resume finish timeout")
            .expect("run2 join");
        assert_eq!(s2, StatusCode::OK, "b2={b2}");
        assert_eq!(
            engine.session_execution_phase("sess-ledger-1"),
            SessionExecutionPhase::Idle
        );
        assert!(engine.session_active_calls("sess-ledger-1").is_empty());

        let batch = engine
            .book
            .sync_session_events("sess-ledger-1", 0, 20)
            .expect("sync ledger");
        assert_eq!(batch.events.len(), 3, "events={:?}", batch.events);
        assert_eq!(batch.events[0].seq, 1);
        assert_eq!(batch.events[0].kind, SessionEventKind::UserTurn);
        assert_eq!(batch.events[1].seq, 2);
        assert_eq!(batch.events[1].kind, SessionEventKind::ToolSuspend);
        assert_eq!(batch.events[2].seq, 3);
        assert_eq!(batch.events[2].kind, SessionEventKind::AssistantTurn);
        for ev in &batch.events {
            assert!(
                !ev.summary.contains(secret),
                "secret leaked into ledger summary: {:?}",
                ev
            );
            assert!(
                ev.summary.chars().count() <= MAX_LEDGER_SUMMARY_CHARS,
                "summary exceeded cap: len={}",
                ev.summary.chars().count()
            );
        }
        let expected_handle = vault.scrub_inbound_text("sess-ledger-1", "session_event", secret);
        assert_ne!(expected_handle, secret);
        assert!(
            batch.events[0].summary.contains(&expected_handle),
            "expected vault handle {expected_handle:?} in {:?}",
            batch.events[0].summary
        );
        assert!(
            batch.events[2].summary.contains(&expected_handle),
            "expected vault handle {expected_handle:?} in {:?}",
            batch.events[2].summary
        );
        assert!(batch.events[2].summary.ends_with('…'));
    }

    #[tokio::test]
    async fn wo_03_4_dynamic_plane_upsert_and_delete_refreshes_known_models_planes() {
        let mut cfg = MoltenConfig {
            execution_planes: vec![plane_spec("local")],
            ..Default::default()
        };
        cfg.features.multi_plane = true;
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path().to_path_buf();
        let logger = Arc::new(RequestLogger::new(&dir));
        let book = Arc::new(BranchBook::new(&dir));
        let task_ledger = Arc::new(TaskLedger::new(&dir));
        let context_store = Arc::new(ContextStore::new(&dir, None, None, None));
        let trace_recorder = Arc::new(TraceRecorder::from_acp_config(&cfg.acp, &dir));
        let fabric = Arc::new(ExecutionFabricRegistry::new());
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
        mcp_pool.set_execution_fabric(fabric.clone());
        let (driver, _rx) = ScriptedDriver::new(&["sess-dyn-models"], 0, false);
        let slot =
            BackendSlot::from_named_driver("acp", &cfg, &dir, driver, true, Vec::new(), None, None);
        let engine = TurnEngine::new_with_slots(
            cfg,
            dir.clone(),
            vec![slot],
            None,
            book,
            task_ledger,
            context_store,
            Some(mcp_pool),
            trace_recorder,
            logger,
        );
        let bindings = Arc::new(SessionPlaneBindings::new(&dir));
        engine.set_plane_bindings(bindings.clone());

        assert_eq!(
            engine.known_execution_plane_ids(),
            vec!["local".to_string()]
        );

        bindings
            .upsert_template(&plane_spec("gpu_dyn"))
            .expect("upsert gpu_dyn template");
        fabric
            .upsert_endpoint(molten_core::planes::PlaneEndpointSpec {
                plane_id: "ep_only".to_string(),
                mcp_url: "http://127.0.0.1:9/mcp".to_string(),
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: None,
            })
            .expect("upsert ep_only endpoint");

        assert_eq!(
            engine.known_execution_plane_ids(),
            vec![
                "ep_only".to_string(),
                "gpu_dyn".to_string(),
                "local".to_string()
            ]
        );

        assert!(bindings.delete_template("gpu_dyn").expect("delete gpu_dyn"));
        assert!(fabric.remove_endpoint("ep_only"));
        assert_eq!(
            engine.known_execution_plane_ids(),
            vec!["local".to_string()]
        );
    }

    #[tokio::test]
    async fn wo_03_4_cross_endpoint_continuous_takeover_has_no_history_duplication() {
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path();
        let (driver1, mut started1) = ScriptedDriver::new(&["sess-a"], 0, true);
        let (engine1, _mcp1) =
            spatiotemporal_03_4_make_engine(dir, MoltenConfig::default(), driver1.clone());

        let (s1, b1, _) = wo_03_2_send_chat_with_body(
            &engine1,
            BTreeMap::new(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "origin-a-1"}]
            }),
            ClientAbort::new(),
            "rid-takeover-a1",
        )
        .await;
        assert_eq!(s1, StatusCode::OK, "b1={b1}");
        assert_eq!(recv_timed(&mut started1, "started1 1").await, Some(1));
        engine1
            .book
            .bind_client_scope_to_session("scope-b-takeover", "sess-a")
            .expect("bind scope-b-takeover");

        let mut b_headers = BTreeMap::new();
        b_headers.insert(
            MOLTEN_CLIENT_SCOPE_HEADER.to_string(),
            "scope-b-takeover".to_string(),
        );
        let (sb1, bb1, _) = wo_03_2_send_chat_with_body(
            &engine1,
            b_headers.clone(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "b-turn-1"}]
            }),
            ClientAbort::new(),
            "rid-takeover-b1",
        )
        .await;
        assert_eq!(sb1, StatusCode::OK, "bb1={bb1}");
        assert_eq!(recv_timed(&mut started1, "started1 2").await, Some(2));

        let (sb2, bb2, _) = wo_03_2_send_chat_with_body(
            &engine1,
            b_headers.clone(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [
                    {"role": "user", "content": "b-turn-1"},
                    {"role": "assistant", "content": "reply-2"},
                    {"role": "user", "content": "b-turn-2"}
                ]
            }),
            ClientAbort::new(),
            "rid-takeover-b2",
        )
        .await;
        assert_eq!(sb2, StatusCode::OK, "bb2={bb2}");
        assert_eq!(recv_timed(&mut started1, "started1 3").await, Some(3));

        let (sb3, bb3, _) = wo_03_2_send_chat_with_body(
            &engine1,
            b_headers.clone(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [
                    {"role": "user", "content": "b-turn-1"},
                    {"role": "assistant", "content": "reply-2"},
                    {"role": "user", "content": "b-turn-2"},
                    {"role": "assistant", "content": "reply-3"},
                    {"role": "user", "content": "b-turn-3"}
                ]
            }),
            ClientAbort::new(),
            "rid-takeover-b3",
        )
        .await;
        assert_eq!(sb3, StatusCode::OK, "bb3={bb3}");
        assert_eq!(recv_timed(&mut started1, "started1 4").await, Some(4));

        let hot_prompts = driver1.prompt_texts.lock().unwrap().clone();
        assert_eq!(hot_prompts.len(), 4);
        assert!(
            !hot_prompts[2].contains("b-turn-1"),
            "p2={}",
            hot_prompts[2]
        );
        assert!(
            !hot_prompts[3].contains("b-turn-1"),
            "p3={}",
            hot_prompts[3]
        );
        assert!(
            !hot_prompts[3].contains("b-turn-2"),
            "p3={}",
            hot_prompts[3]
        );
        assert_eq!(
            engine1
                .book
                .resolve_session_selector("sess-a")
                .expect("branch sess-a")
                .turn_items,
            Some(5)
        );
        drop(engine1);

        let (driver2, mut started2) = ScriptedDriver::new(&["sess-b-cold"], 0, true);
        let (engine2, _mcp2) =
            spatiotemporal_03_4_make_engine(dir, MoltenConfig::default(), driver2.clone());
        let (sb4, bb4, hb4) = wo_03_2_send_chat_with_body(
            &engine2,
            b_headers,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [
                    {"role": "user", "content": "b-turn-1"},
                    {"role": "assistant", "content": "reply-2"},
                    {"role": "user", "content": "b-turn-2"},
                    {"role": "assistant", "content": "reply-3"},
                    {"role": "user", "content": "b-turn-3"},
                    {"role": "assistant", "content": "reply-4"},
                    {"role": "user", "content": "b-turn-4"}
                ]
            }),
            ClientAbort::new(),
            "rid-takeover-b4-cold",
        )
        .await;
        assert_eq!(sb4, StatusCode::OK, "bb4={bb4}");
        assert_eq!(recv_timed(&mut started2, "started2 1").await, Some(1));
        assert_eq!(
            test_header(&hb4, MOLTEN_SESSION_HEADER),
            Some("sess-b-cold")
        );
        let cold_prompt = driver2.prompt_texts.lock().unwrap()[0].clone();
        for token in [
            "origin-a-1",
            "reply-1",
            "b-turn-1",
            "reply-2",
            "b-turn-2",
            "reply-3",
            "b-turn-3",
            "reply-4",
            "b-turn-4",
        ] {
            assert_eq!(
                cold_prompt.matches(token).count(),
                1,
                "expected '{token}' once in cold prompt: {cold_prompt}"
            );
        }
        let transcript_joined = engine2
            .book
            .session_transcript("sess-b-cold")
            .iter()
            .filter_map(|m| m.get("content").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n");
        for token in ["origin-a-1", "b-turn-1", "b-turn-2", "b-turn-3", "b-turn-4"] {
            assert_eq!(
                transcript_joined.matches(token).count(),
                1,
                "expected '{token}' once in transcript: {transcript_joined}"
            );
        }
        assert_eq!(
            engine2
                .book
                .grafted_session_for_scope("scope-b-takeover")
                .map(|b| b.session_id),
            Some("sess-b-cold".to_string())
        );
    }

    #[tokio::test]
    async fn wo_03_4_implicit_grafted_subagent_detaches_and_child_finish_keeps_latest_on_parent() {
        let mut plane_c = plane_spec("plane_c").with_client_mcp(true);
        plane_c
            .params
            .insert("cwd".to_string(), json!("/remote/plane-c/ws"));
        let mut cfg = MoltenConfig {
            execution_planes: vec![plane_spec("local"), plane_c],
            ..Default::default()
        };
        cfg.features.multi_plane = true;
        let (driver, mut started_rx) =
            ScriptedDriver::new(&["sess-parent-g", "sess-sub-g1", "sess-sub-g2"], 2, false);
        let (_tmp, engine, mcp_pool) = make_wo_03_2_engine(cfg, driver.clone());

        let mut parent_headers = BTreeMap::new();
        parent_headers.insert(MOLTEN_PLANES_HEADER.to_string(), "plane_c".to_string());
        parent_headers.insert(MOLTEN_CLIENT_MCP_HEADER.to_string(), "true".to_string());
        parent_headers.insert(
            "x-session-id".to_string(),
            "graft-parent-client".to_string(),
        );
        let seed_msg = json!({"role": "user", "content": "init grafted parent"});
        let (seed_s, seed_b, _) = wo_03_2_send_chat_with_body(
            &engine,
            parent_headers.clone(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [seed_msg.clone()]
            }),
            ClientAbort::new(),
            "rid-gp-seed",
        )
        .await;
        assert_eq!(seed_s, StatusCode::OK, "seed={seed_b}");
        assert_eq!(recv_timed(&mut started_rx, "started_rx 1").await, Some(1));
        engine
            .book
            .bind_client_scope_to_session("graft-parent-client", "sess-parent-g")
            .expect("bind implicit graft");

        let parent_run = {
            let engine = engine.clone();
            tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine,
                    parent_headers,
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [
                            seed_msg,
                            {"role": "assistant", "content": "reply-1"},
                            {"role": "user", "content": "spawn grafted subagents"}
                        ]
                    }),
                    ClientAbort::new(),
                    "rid-gp-2",
                )
                .await
            })
        };
        assert_eq!(recv_timed(&mut started_rx, "started_rx 2").await, Some(2));
        let parent_turn = spatiotemporal_03_4_wait_active_turn(&engine, "sess-parent-g").await;
        let (parked, _parked_rx) = ParkedMcpCall::new(
            Some("req-gp-sub".to_string()),
            "mcp__local__Agent".to_string(),
            json!({"prompt": "parallel child work"}),
        );
        parent_turn.inner.lock().unwrap().pending.push(parked);
        engine.suspend_turn(&parent_turn);
        let (ps, _, _) = tokio::time::timeout(Duration::from_secs(2), parent_run)
            .await
            .expect("parent suspend timeout")
            .expect("parent join");
        assert_eq!(ps, StatusCode::OK);

        // Concurrent subagents only carry grafted x-session-id (no x-molten-session).
        let mut sub_headers = BTreeMap::new();
        sub_headers.insert(
            "x-session-id".to_string(),
            "graft-parent-client".to_string(),
        );
        let (r1, r2) = tokio::join!(
            wo_03_2_send_chat_with_body(
                &engine,
                sub_headers.clone(),
                json!({
                    "model": "mock-model",
                    "stream": false,
                    "messages": [{"role": "user", "content": "implicit subagent alpha"}]
                }),
                ClientAbort::new(),
                "rid-gp-sub1",
            ),
            wo_03_2_send_chat_with_body(
                &engine,
                sub_headers,
                json!({
                    "model": "mock-model",
                    "stream": false,
                    "messages": [{"role": "user", "content": "implicit subagent beta"}]
                }),
                ClientAbort::new(),
                "rid-gp-sub2",
            ),
        );
        assert_eq!(r1.0, StatusCode::OK, "sub1={}", r1.1);
        assert_eq!(r2.0, StatusCode::OK, "sub2={}", r2.1);
        let child1 = test_header(&r1.2, MOLTEN_SESSION_HEADER)
            .expect("child1")
            .to_string();
        let child2 = test_header(&r2.2, MOLTEN_SESSION_HEADER)
            .expect("child2")
            .to_string();
        assert_ne!(child1, "sess-parent-g");
        assert_ne!(child2, "sess-parent-g");
        assert_eq!(
            mcp_pool.session_target_plane(&child1).map(|p| p.id),
            Some("plane_c".to_string())
        );
        assert_eq!(
            engine.parent_session_for_subagent(&child1),
            Some("sess-parent-g".to_string())
        );
        assert_eq!(
            engine.parent_session_for_subagent(&child2),
            Some("sess-parent-g".to_string())
        );
        // Children finished with newer timestamps, yet latest must stay on parent.
        assert_eq!(
            engine
                .resolve_branch_selector("latest")
                .expect("latest branch")
                .session_id,
            "sess-parent-g"
        );
        assert_eq!(
            engine
                .find_active_turn_for_selector("latest")
                .expect("latest active")
                .0,
            "sess-parent-g"
        );
        let activated = engine.activate_session("latest").expect("activate latest");
        assert_eq!(activated.session_id, "sess-parent-g");
    }

    struct MultiGateDriver {
        session_ids: Mutex<VecDeque<String>>,
        prompt_calls: AtomicUsize,
        gates: Mutex<HashMap<usize, tokio::sync::oneshot::Receiver<()>>>,
        started_tx: mpsc::UnboundedSender<usize>,
    }

    impl MultiGateDriver {
        fn new(
            session_ids: &[&str],
            park_calls: &[usize],
        ) -> (
            Arc<Self>,
            mpsc::UnboundedReceiver<usize>,
            HashMap<usize, tokio::sync::oneshot::Sender<()>>,
        ) {
            let (started_tx, started_rx) = mpsc::unbounded_channel();
            let mut gates = HashMap::new();
            let mut releases = HashMap::new();
            for &idx in park_calls {
                let (tx, rx) = tokio::sync::oneshot::channel();
                gates.insert(idx, rx);
                releases.insert(idx, tx);
            }
            (
                Arc::new(Self {
                    session_ids: Mutex::new(session_ids.iter().map(|s| (*s).to_string()).collect()),
                    prompt_calls: AtomicUsize::new(0),
                    gates: Mutex::new(gates),
                    started_tx,
                }),
                started_rx,
                releases,
            )
        }
    }

    impl ReasoningDriver for MultiGateDriver {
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
            Box::pin(async move { Ok(spatiotemporal_03_4_models()) })
        }

        fn new_session<'life0, 'async_trait>(
            &'life0 self,
            _opts: SessionOpenOptions,
        ) -> Pin<Box<dyn Future<Output = Result<OpenedSession, DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            let sid = self
                .session_ids
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| format!("sess-extra-{}", uuid::Uuid::new_v4()));
            Box::pin(async move {
                Ok(OpenedSession {
                    session_id: sid,
                    models: spatiotemporal_03_4_models(),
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
            let call_idx = self.prompt_calls.fetch_add(1, Ordering::SeqCst) + 1;
            let gate = self.gates.lock().unwrap().remove(&call_idx);
            let _ = self.started_tx.send(call_idx);
            Box::pin(async move {
                if let Some(rx) = gate {
                    let _ = rx.await;
                }
                Ok(PromptOutcome {
                    response: format!("reply-{call_idx}"),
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

    async fn spawn_latest_probe_server(
        cfg: &MoltenConfig,
        dir: &std::path::Path,
        engine: Arc<TurnEngine>,
        mcp_pool: Arc<McpPoolManager>,
        fabric: Arc<ExecutionFabricRegistry>,
    ) -> String {
        let vault = engine
            .vault_store()
            .unwrap_or_else(|| Arc::new(SessionVaultStore::new()));
        let mcp_state = Arc::new(
            crate::control_mcp::ControlMcpState::from_config(
                cfg,
                engine.plane_bindings(),
                Arc::clone(&engine.book),
                vault,
                Arc::clone(&engine) as Arc<dyn SessionRuntimeInspector>,
            )
            .with_state_dir(dir.to_path_buf())
            .with_mcp_pool(Arc::clone(&mcp_pool))
            .with_execution_fabric(Arc::clone(&fabric)),
        );
        let state_ctx = Arc::new(crate::state_api::StateApiContext {
            key: cfg.key.clone(),
            ssh_auth: None,
            static_planes: cfg.execution_planes.clone(),
            static_workspaces: cfg.normalized_workspace_planes(),
            static_default_plane: cfg.normalized_default_plane(),
            state_dir: dir.to_path_buf(),
            book: Arc::clone(&engine.book),
            bindings: engine.plane_bindings(),
            context_store: Arc::clone(&engine.context_store),
            execution_fabric: fabric,
            mcp_pool: Some(mcp_pool),
            inspector: Arc::clone(&engine) as Arc<dyn SessionRuntimeInspector>,
            models_provider: Arc::new(Vec::new),
            on_session_delete: None,
        });
        let app = axum::Router::new()
            .merge(crate::control_mcp::unified_mcp_router(mcp_state))
            .merge(crate::state_api::state_api_router(state_ctx));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind latest probe server");
        let addr = listener.local_addr().expect("local addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}")
    }

    async fn mcp_session_sync_raw(
        client: &reqwest::Client,
        base_url: &str,
        key: &str,
        args: Value,
    ) -> Value {
        let res = client
            .post(format!("{base_url}/v1/mcp"))
            .header("authorization", format!("Bearer {key}"))
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_sync",
                    "arguments": args
                }
            }))
            .send()
            .await
            .expect("mcp session sync request");
        assert_eq!(res.status(), StatusCode::OK);
        res.json().await.expect("mcp json")
    }

    async fn mcp_session_sync_call(
        client: &reqwest::Client,
        base_url: &str,
        key: &str,
        args: Value,
    ) -> Value {
        let body = mcp_session_sync_raw(client, base_url, key, args).await;
        assert_ne!(
            body["result"]["isError"],
            json!(true),
            "mcp session sync returned error: {body}"
        );
        body["result"]["structuredContent"].clone()
    }

    async fn rest_get_json(
        client: &reqwest::Client,
        url: String,
        key: &str,
    ) -> (StatusCode, Value) {
        let res = client
            .get(url)
            .header("authorization", format!("Bearer {key}"))
            .send()
            .await
            .expect("rest get");
        let status = res.status();
        let body: Value = res.json().await.expect("rest json");
        (status, body)
    }

    #[tokio::test]
    async fn wo_03_4_subagent_finish_preserves_mcp_rest_latest_and_allows_concurrent_main() {
        let mut plane_c = plane_spec("plane_c").with_client_mcp(true);
        plane_c
            .params
            .insert("cwd".to_string(), json!("/remote/plane-c/ws"));
        let mut cfg = MoltenConfig {
            key: "test-key".to_string(),
            execution_planes: vec![plane_spec("local"), plane_c],
            ..Default::default()
        };
        cfg.features.multi_plane = true;
        let tmp = TempDir::new().expect("tempdir");
        let (driver, mut started_rx, mut releases) = MultiGateDriver::new(
            &[
                "sess-lat-parent",
                "sess-lat-sub1",
                "sess-lat-main-b",
                "sess-lat-sub2",
                "sess-lat-main-c",
            ],
            &[2, 3],
        );
        let (engine, mcp_pool) = spatiotemporal_03_4_make_engine(tmp.path(), cfg.clone(), driver);
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        mcp_pool.set_execution_fabric(Arc::clone(&fabric));
        let base_url = spawn_latest_probe_server(
            &cfg,
            tmp.path(),
            Arc::clone(&engine),
            mcp_pool.clone(),
            fabric,
        )
        .await;
        let client = test_http_client();

        // Seed parent session turn 1 and persist its BranchRecord with its workspace.
        let mut parent_headers = BTreeMap::new();
        parent_headers.insert(MOLTEN_PLANES_HEADER.to_string(), "plane_c".to_string());
        parent_headers.insert(MOLTEN_CLIENT_MCP_HEADER.to_string(), "true".to_string());
        parent_headers.insert("x-session-id".to_string(), "scope_c2".to_string());
        parent_headers.insert(
            MOLTEN_WORKSPACE_HEADER.to_string(),
            "/remote/plane-c/ws".to_string(),
        );
        let seed_msg = json!({"role": "user", "content": "init grafted parent"});
        let (seed_s, seed_b, _) = wo_03_2_send_chat_with_body(
            &engine,
            parent_headers.clone(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [seed_msg.clone()]
            }),
            ClientAbort::new(),
            "rid-lat-seed",
        )
        .await;
        assert_eq!(seed_s, StatusCode::OK, "seed={seed_b}");
        assert_eq!(recv_timed(&mut started_rx, "started_rx 1").await, Some(1));

        // Takeover scope_c2 via real MCP molten_session_sync.
        let takeover = mcp_session_sync_call(
            &client,
            &base_url,
            &cfg.key,
            json!({
                "session_id": "sess-lat-parent",
                "activate": true,
                "client_scope": "scope_c2"
            }),
        )
        .await;
        assert_eq!(takeover["sessionId"], json!("sess-lat-parent"));
        let parent_at_before = engine
            .book
            .resolve_session_selector("sess-lat-parent")
            .expect("parent branch")
            .at;
        let parent_fp = text_fp("scope_c2");

        // Parent turn 2 suspends Agent tool call.
        let parent_run = {
            let engine = engine.clone();
            tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine,
                    parent_headers,
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [
                            seed_msg,
                            {"role": "assistant", "content": "reply-1"},
                            {"role": "user", "content": "spawn subagent"}
                        ]
                    }),
                    ClientAbort::new(),
                    "rid-lat-parent-2",
                )
                .await
            })
        };
        assert_eq!(recv_timed(&mut started_rx, "started_rx 2").await, Some(2));
        let parent_turn = spatiotemporal_03_4_wait_active_turn(&engine, "sess-lat-parent").await;
        let (parent_parked, _parent_parked_rx) = ParkedMcpCall::new(
            Some("req-lat-agent".to_string()),
            "mcp__local__Agent".to_string(),
            json!({"prompt": "child work"}),
        );
        parent_turn
            .inner
            .lock()
            .unwrap()
            .pending
            .push(parent_parked);
        engine.suspend_turn(&parent_turn);
        let (ps, _, _) = tokio::time::timeout(Duration::from_secs(2), parent_run)
            .await
            .expect("parent suspend timeout")
            .expect("parent join");
        assert_eq!(ps, StatusCode::OK);

        // Concurrent subagent carries only grafted scope_c2, inherits plane_c, suspends its own tool,
        // resumes after client approval, and finishes with its real timestamp strictly after parent's.
        let mut sub_headers = BTreeMap::new();
        sub_headers.insert("x-session-id".to_string(), "scope_c2".to_string());
        let sub_user_msg = json!({"role": "user", "content": "subagent work"});
        let sub_run = {
            let engine = engine.clone();
            let sub_headers = sub_headers.clone();
            let sub_user_msg = sub_user_msg.clone();
            tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine,
                    sub_headers,
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [sub_user_msg]
                    }),
                    ClientAbort::new(),
                    "rid-lat-sub-1",
                )
                .await
            })
        };
        assert_eq!(recv_timed(&mut started_rx, "started_rx 3").await, Some(3));
        let child_turn = spatiotemporal_03_4_wait_active_turn(&engine, "sess-lat-sub1").await;
        let (child_parked, child_parked_rx) = ParkedMcpCall::new(
            Some("req-lat-read".to_string()),
            "mcp__plane_c__Read".to_string(),
            json!({"file_path": "/remote/plane-c/ws/a.txt"}),
        );
        let child_call_id = child_parked.openai_id.clone();
        child_turn.inner.lock().unwrap().pending.push(child_parked);
        engine.suspend_turn(&child_turn);
        let (cs1, cb1, ch1) = tokio::time::timeout(Duration::from_secs(2), sub_run)
            .await
            .expect("child suspend timeout")
            .expect("child join");
        assert_eq!(cs1, StatusCode::OK, "child suspend={cb1}");
        let child_sid = test_header(&ch1, MOLTEN_SESSION_HEADER)
            .expect("child sid")
            .to_string();
        assert_eq!(child_sid, "sess-lat-sub1");
        assert_eq!(
            test_header(&ch1, MOLTEN_EXECUTION_PLANE_HEADER),
            Some("plane_c")
        );
        assert_eq!(
            engine.parent_session_for_subagent(&child_sid),
            Some("sess-lat-parent".to_string())
        );

        let mut child_resume_headers = BTreeMap::new();
        child_resume_headers.insert(MOLTEN_SESSION_HEADER.to_string(), child_sid.clone());
        let child_resume = {
            let engine = engine.clone();
            let child_call_id = child_call_id.clone();
            tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine,
                    child_resume_headers,
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [
                            sub_user_msg,
                            {
                                "role": "assistant",
                                "content": Value::Null,
                                "tool_calls": [{
                                    "id": child_call_id,
                                    "type": "function",
                                    "function": {
                                        "name": "mcp__plane_c__Read",
                                        "arguments": "{\"file_path\":\"/remote/plane-c/ws/a.txt\"}"
                                    }
                                }]
                            },
                            {
                                "role": "tool",
                                "tool_call_id": child_call_id,
                                "content": "approved-read-body"
                            }
                        ]
                    }),
                    ClientAbort::new(),
                    "rid-lat-sub-1-resume",
                )
                .await
            })
        };
        let tool_resp = tokio::time::timeout(Duration::from_secs(2), child_parked_rx)
            .await
            .expect("child tool answer timeout")
            .expect("child tool rx");
        assert!(!tool_resp.is_error);
        tokio::time::sleep(Duration::from_millis(20)).await;
        let t_sub1_before = now_ms();
        let _ = releases.remove(&3).expect("gate 3").send(());
        let (cs2, cb2, _) = tokio::time::timeout(Duration::from_secs(2), child_resume)
            .await
            .expect("child resume timeout")
            .expect("child resume join");
        let t_sub1_after = now_ms();
        assert_eq!(cs2, StatusCode::OK, "child resume={cb2}");

        // Positive control: MCP latest and REST /v1/sessions/latest/events remain on parent (latest committed main).
        let mcp_latest = mcp_session_sync_call(
            &client,
            &base_url,
            &cfg.key,
            json!({"session_id": "latest", "activate": false}),
        )
        .await;
        assert_eq!(mcp_latest["sessionId"], json!("sess-lat-parent"));
        let (rs_latest, rest_latest) = rest_get_json(
            &client,
            format!("{base_url}/v1/sessions/latest/events?since_seq=0&limit=50"),
            &cfg.key,
        )
        .await;
        assert_eq!(rs_latest, StatusCode::OK);
        assert_eq!(rest_latest["sessionId"], json!("sess-lat-parent"));

        // Explicit child identity remains queryable via REST and MCP without claiming parent's client_session_fp.
        let (rs_child, rest_child) = rest_get_json(
            &client,
            format!("{base_url}/v1/sessions/{child_sid}"),
            &cfg.key,
        )
        .await;
        assert_eq!(rs_child, StatusCode::OK, "child get={rest_child}");
        assert_eq!(rest_child["sessionId"], json!(child_sid));
        assert_eq!(rest_child["parentSessionId"], json!("sess-lat-parent"));
        assert_eq!(rest_child["effectivePlane"], json!("plane_c"));
        assert!(rest_child["items"].as_u64().unwrap_or(0) >= 1);
        let (rs_child_ev, rest_child_ev) = rest_get_json(
            &client,
            format!("{base_url}/v1/sessions/{child_sid}/events?since_seq=0&limit=50"),
            &cfg.key,
        )
        .await;
        assert_eq!(rs_child_ev, StatusCode::OK);
        assert_eq!(rest_child_ev["sessionId"], json!(child_sid));
        let mcp_child = mcp_session_sync_call(
            &client,
            &base_url,
            &cfg.key,
            json!({"session_id": child_sid, "activate": false}),
        )
        .await;
        assert_eq!(mcp_child["sessionId"], json!(child_sid));

        // Child is persisted with its REAL activity timestamp (not forged below parent) and without parent's fp/scope.
        let child_branch = engine
            .book
            .resolve_session_selector(&child_sid)
            .expect("child persisted branch");
        assert!(
            child_branch.at > parent_at_before,
            "expected real child timestamp > parent ({}), got {}",
            parent_at_before,
            child_branch.at
        );
        assert!(
            (t_sub1_before..=t_sub1_after).contains(&child_branch.at),
            "expected child timestamp in [{t_sub1_before}, {t_sub1_after}], got {}",
            child_branch.at
        );
        assert_eq!(child_branch.client_session_fp, None);
        assert_eq!(
            engine
                .book
                .plane_binding(&child_sid)
                .and_then(|b| b.client_session_fp),
            None
        );
        assert_eq!(
            engine.book.session_id_for_client(&parent_fp),
            Some("sess-lat-parent".to_string())
        );
        assert_eq!(
            engine
                .book
                .grafted_session_for_scope("scope_c2")
                .map(|b| b.session_id),
            Some("sess-lat-parent".to_string())
        );
        let parent_events = engine
            .book
            .sync_session_events("sess-lat-parent", 0, 50)
            .expect("parent ledger");
        assert!(
            parent_events
                .events
                .iter()
                .any(|e| e.subagent_session_id.as_deref() == Some(child_sid.as_str()))
        );

        // Cold restart persistence: reopened BranchBook AND a fresh TurnEngine (empty in-memory
        // subagent_parents) keep latest on parent and child explicitly queryable with its real timestamp.
        let reopened = BranchBook::new(tmp.path());
        assert_eq!(
            reopened
                .resolve_session_selector("latest")
                .expect("reopened latest")
                .session_id,
            "sess-lat-parent"
        );
        assert_eq!(
            reopened
                .sync_session_events("latest", 0, 50)
                .expect("reopened latest events")
                .session_id,
            "sess-lat-parent"
        );
        let reopened_child = reopened
            .resolve_session_selector(&child_sid)
            .expect("reopened child");
        assert_eq!(reopened_child.session_id, child_sid);
        assert_eq!(reopened_child.at, child_branch.at);
        assert_eq!(reopened_child.client_session_fp, None);
        assert_eq!(
            reopened.session_id_for_client(&parent_fp),
            Some("sess-lat-parent".to_string())
        );
        let (restart_driver, _, _) = MultiGateDriver::new(&[], &[]);
        let (restarted_engine, _) =
            spatiotemporal_03_4_make_engine(tmp.path(), cfg.clone(), restart_driver);
        assert_eq!(
            restarted_engine
                .resolve_branch_selector("latest")
                .expect("restarted engine latest")
                .session_id,
            "sess-lat-parent"
        );

        // Explicit continuation of completed child succeeds with updated real timestamp without hijacking latest.
        tokio::time::sleep(Duration::from_millis(20)).await;
        let t_cont_before = now_ms();
        let mut child_cont_headers = BTreeMap::new();
        child_cont_headers.insert(MOLTEN_SESSION_HEADER.to_string(), child_sid.clone());
        let (cc_s, cc_b, _) = wo_03_2_send_chat_with_body(
            &engine,
            child_cont_headers,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "follow-up on child"}]
            }),
            ClientAbort::new(),
            "rid-lat-sub-1-cont",
        )
        .await;
        let t_cont_after = now_ms();
        assert_eq!(cc_s, StatusCode::OK, "child cont={cc_b}");
        let child_cont_branch = engine
            .book
            .resolve_session_selector(&child_sid)
            .expect("child persisted after cont");
        assert!(
            child_cont_branch.at > child_branch.at
                && (t_cont_before..=t_cont_after).contains(&child_cont_branch.at),
            "expected cont timestamp > {} in [{t_cont_before}, {t_cont_after}], got {}",
            child_branch.at,
            child_cont_branch.at
        );
        assert_eq!(child_cont_branch.client_session_fp, None);
        let mcp_after_cont = mcp_session_sync_call(
            &client,
            &base_url,
            &cfg.key,
            json!({"session_id": "latest", "activate": false}),
        )
        .await;
        assert_eq!(mcp_after_cont["sessionId"], json!("sess-lat-parent"));

        // Negative control: concurrent ordinary main session B (X) finishes after P committed;
        // while P remains suspended (uncommitted turn 2), subagent S2 finishes later and must
        // keep latest on X (neither hijacked by S2 nor pulled back to uncommitted P).
        tokio::time::sleep(Duration::from_millis(20)).await;
        let mut main_b_headers = BTreeMap::new();
        main_b_headers.insert("x-session-id".to_string(), "main-b-scope".to_string());
        main_b_headers.insert(
            MOLTEN_WORKSPACE_HEADER.to_string(),
            "/other/main-b/ws".to_string(),
        );
        let (mb_s, mb_b, mb_h) = wo_03_2_send_chat_with_body(
            &engine,
            main_b_headers,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "main B"}]
            }),
            ClientAbort::new(),
            "rid-lat-main-b",
        )
        .await;
        assert_eq!(mb_s, StatusCode::OK, "main_b={mb_b}");
        assert_eq!(
            test_header(&mb_h, MOLTEN_SESSION_HEADER),
            Some("sess-lat-main-b")
        );
        assert_eq!(engine.parent_session_for_subagent("sess-lat-main-b"), None);
        let main_b_at = engine
            .book
            .resolve_session_selector("sess-lat-main-b")
            .expect("main B branch")
            .at;

        tokio::time::sleep(Duration::from_millis(20)).await;
        let t_sub2_before = now_ms();
        let (s2, b2, h2) = wo_03_2_send_chat_with_body(
            &engine,
            sub_headers,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "second concurrent subagent"}]
            }),
            ClientAbort::new(),
            "rid-lat-sub-2",
        )
        .await;
        let t_sub2_after = now_ms();
        assert_eq!(s2, StatusCode::OK, "sub2={b2}");
        let child2_sid = test_header(&h2, MOLTEN_SESSION_HEADER)
            .expect("child2 sid")
            .to_string();
        assert_eq!(child2_sid, "sess-lat-sub2");
        assert_eq!(
            engine.parent_session_for_subagent(&child2_sid),
            Some("sess-lat-parent".to_string())
        );
        let child2_branch = engine
            .book
            .resolve_session_selector(&child2_sid)
            .expect("child2 persisted branch");
        assert!(
            child2_branch.at > main_b_at
                && (t_sub2_before..=t_sub2_after).contains(&child2_branch.at),
            "expected child2 timestamp > main_b ({main_b_at}) in [{t_sub2_before}, {t_sub2_after}], got {}",
            child2_branch.at
        );
        assert_eq!(child2_branch.client_session_fp, None);

        let mcp_after_sub2 = mcp_session_sync_call(
            &client,
            &base_url,
            &cfg.key,
            json!({"session_id": "latest", "activate": false}),
        )
        .await;
        assert_eq!(mcp_after_sub2["sessionId"], json!("sess-lat-main-b"));
        let (_, rest_after_sub2) = rest_get_json(
            &client,
            format!("{base_url}/v1/sessions/latest/events?since_seq=0&limit=50"),
            &cfg.key,
        )
        .await;
        assert_eq!(rest_after_sub2["sessionId"], json!("sess-lat-main-b"));
        let reopened_after_s2 = BranchBook::new(tmp.path());
        assert_eq!(
            reopened_after_s2
                .resolve_session_selector("latest")
                .expect("reopened latest after s2")
                .session_id,
            "sess-lat-main-b"
        );
        assert_eq!(
            reopened_after_s2
                .resolve_session_selector(&child2_sid)
                .expect("reopened child2")
                .at,
            child2_branch.at
        );
        let (restart_driver2, _, _) = MultiGateDriver::new(&[], &[]);
        let (restarted_engine2, _) =
            spatiotemporal_03_4_make_engine(tmp.path(), cfg.clone(), restart_driver2);
        assert_eq!(
            restarted_engine2
                .resolve_branch_selector("latest")
                .expect("restarted engine2 latest")
                .session_id,
            "sess-lat-main-b"
        );
        assert_eq!(
            engine
                .book
                .resolve_session_selector("sess-lat-parent")
                .expect("parent still intact")
                .at,
            parent_at_before,
            "subagent finish must not rewrite parent timestamp"
        );

        // Positive control: a fresh ordinary main session C advances latest normally.
        tokio::time::sleep(Duration::from_millis(20)).await;
        let mut main_c_headers = BTreeMap::new();
        main_c_headers.insert("x-session-id".to_string(), "main-c-scope".to_string());
        main_c_headers.insert(
            MOLTEN_WORKSPACE_HEADER.to_string(),
            "/other/main-c/ws".to_string(),
        );
        let (mc_s, mc_b, mc_h) = wo_03_2_send_chat_with_body(
            &engine,
            main_c_headers,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "main C"}]
            }),
            ClientAbort::new(),
            "rid-lat-main-c",
        )
        .await;
        assert_eq!(mc_s, StatusCode::OK, "main_c={mc_b}");
        assert_eq!(
            test_header(&mc_h, MOLTEN_SESSION_HEADER),
            Some("sess-lat-main-c")
        );
        assert_eq!(engine.parent_session_for_subagent("sess-lat-main-c"), None);

        let mcp_after_c = mcp_session_sync_call(
            &client,
            &base_url,
            &cfg.key,
            json!({"session_id": "latest", "activate": false}),
        )
        .await;
        assert_eq!(mcp_after_c["sessionId"], json!("sess-lat-main-c"));
        let (_, rest_after_c) = rest_get_json(
            &client,
            format!("{base_url}/v1/sessions/latest/events?since_seq=0&limit=50"),
            &cfg.key,
        )
        .await;
        assert_eq!(rest_after_c["sessionId"], json!("sess-lat-main-c"));

        if let Some(tx) = releases.remove(&2) {
            let _ = tx.send(());
        }
    }

    #[tokio::test]
    async fn wo_03_4_first_turn_suspended_parent_subagent_skips_book_latest_hijack() {
        let mut plane_c = plane_spec("plane_c").with_client_mcp(true);
        plane_c
            .params
            .insert("cwd".to_string(), json!("/remote/plane-c/ws"));
        let mut cfg = MoltenConfig {
            key: "test-key".to_string(),
            execution_planes: vec![plane_spec("local"), plane_c],
            ..Default::default()
        };
        cfg.features.multi_plane = true;
        let tmp = TempDir::new().expect("tempdir");
        let (driver, mut started_rx, mut releases) =
            MultiGateDriver::new(&["sess-first-parent", "sess-first-sub"], &[1]);
        let (engine, mcp_pool) = spatiotemporal_03_4_make_engine(tmp.path(), cfg.clone(), driver);
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        mcp_pool.set_execution_fabric(Arc::clone(&fabric));
        let base_url =
            spawn_latest_probe_server(&cfg, tmp.path(), Arc::clone(&engine), mcp_pool, fabric)
                .await;
        let client = test_http_client();

        let mut parent_headers = BTreeMap::new();
        parent_headers.insert(MOLTEN_PLANES_HEADER.to_string(), "plane_c".to_string());
        parent_headers.insert(MOLTEN_CLIENT_MCP_HEADER.to_string(), "true".to_string());
        let parent_run = {
            let engine = engine.clone();
            tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine,
                    parent_headers,
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [{"role": "user", "content": "first turn parent"}]
                    }),
                    ClientAbort::new(),
                    "rid-first-parent",
                )
                .await
            })
        };
        assert_eq!(recv_timed(&mut started_rx, "started_rx 1").await, Some(1));
        let parent_turn = spatiotemporal_03_4_wait_active_turn(&engine, "sess-first-parent").await;
        let (parked, _rx) = ParkedMcpCall::new(
            Some("req-first-agent".to_string()),
            "mcp__local__Agent".to_string(),
            json!({"prompt": "child before parent commit"}),
        );
        parent_turn.inner.lock().unwrap().pending.push(parked);
        engine.suspend_turn(&parent_turn);
        let (ps, _, _) = tokio::time::timeout(Duration::from_secs(2), parent_run)
            .await
            .expect("first parent suspend timeout")
            .expect("first parent join");
        assert_eq!(ps, StatusCode::OK);
        assert!(engine.book.all().is_empty());

        let t_sub_before = now_ms();
        let mut sub_headers = BTreeMap::new();
        sub_headers.insert(MOLTEN_SESSION_HEADER.to_string(), "latest".to_string());
        let (cs, cb, ch) = wo_03_2_send_chat_with_body(
            &engine,
            sub_headers,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "child finishes first"}]
            }),
            ClientAbort::new(),
            "rid-first-sub",
        )
        .await;
        let t_sub_after = now_ms();
        assert_eq!(cs, StatusCode::OK, "first sub={cb}");
        let child_sid = test_header(&ch, MOLTEN_SESSION_HEADER)
            .expect("first child sid")
            .to_string();
        assert_eq!(child_sid, "sess-first-sub");
        assert_eq!(
            engine.parent_session_for_subagent(&child_sid),
            Some("sess-first-parent".to_string())
        );

        // Child IS persisted with its real timestamp and parent metadata, yet book latest stays NotFound.
        let child_branch = engine
            .book
            .resolve_session_selector(&child_sid)
            .expect("child persisted in session_branches");
        assert!(
            (t_sub_before..=t_sub_after).contains(&child_branch.at),
            "expected child real timestamp in [{t_sub_before}, {t_sub_after}], got {}",
            child_branch.at
        );
        assert_eq!(child_branch.client_session_fp, None);
        assert!(matches!(
            engine.book.resolve_session_selector("latest"),
            Err(SessionSelectorError::NotFound(_))
        ));
        assert!(matches!(
            engine.resolve_branch_selector("latest"),
            Err(SessionSelectorError::NotFound(_))
        ));

        // Live MCP/REST latest fallback resolves to the in-flight parent, never the finished child.
        let mcp_latest = mcp_session_sync_call(
            &client,
            &base_url,
            &cfg.key,
            json!({"session_id": "latest", "activate": false}),
        )
        .await;
        assert_eq!(mcp_latest["sessionId"], json!("sess-first-parent"));
        let (rs_latest, rest_latest) = rest_get_json(
            &client,
            format!("{base_url}/v1/sessions/latest/events?since_seq=0&limit=50"),
            &cfg.key,
        )
        .await;
        assert_eq!(rs_latest, StatusCode::OK);
        assert_eq!(rest_latest["sessionId"], json!("sess-first-parent"));

        // Explicit in-process lookup and parent ledger aggregation still work.
        let (rs_child, rest_child) = rest_get_json(
            &client,
            format!("{base_url}/v1/sessions/{child_sid}"),
            &cfg.key,
        )
        .await;
        assert_eq!(
            rs_child,
            StatusCode::OK,
            "in-process child get={rest_child}"
        );
        assert_eq!(rest_child["sessionId"], json!(child_sid));
        assert_eq!(rest_child["parentSessionId"], json!("sess-first-parent"));
        let (rs_child_ev, rest_child_ev) = rest_get_json(
            &client,
            format!("{base_url}/v1/sessions/{child_sid}/events?since_seq=0&limit=50"),
            &cfg.key,
        )
        .await;
        assert_eq!(rs_child_ev, StatusCode::OK);
        assert_eq!(rest_child_ev["sessionId"], json!(child_sid));
        let mcp_child = mcp_session_sync_call(
            &client,
            &base_url,
            &cfg.key,
            json!({"session_id": child_sid, "activate": false}),
        )
        .await;
        assert_eq!(mcp_child["sessionId"], json!(child_sid));
        let parent_events = engine
            .book
            .sync_session_events("sess-first-parent", 0, 50)
            .expect("parent ledger");
        assert!(
            parent_events
                .events
                .iter()
                .any(|e| e.subagent_session_id.as_deref() == Some(child_sid.as_str()))
        );

        // Cold restart before parent commits: latest must stay NotFound on both Book and dual endpoints,
        // while explicit child lookup still succeeds with the real persisted timestamp.
        let reopened = BranchBook::new(tmp.path());
        assert!(matches!(
            reopened.resolve_session_selector("latest"),
            Err(SessionSelectorError::NotFound(_))
        ));
        let reopened_child = reopened
            .resolve_session_selector(&child_sid)
            .expect("reopened first child");
        assert_eq!(reopened_child.at, child_branch.at);
        assert_eq!(reopened_child.client_session_fp, None);

        let (restart_driver, _, _) = MultiGateDriver::new(&[], &[]);
        let (restarted_engine, restarted_pool) =
            spatiotemporal_03_4_make_engine(tmp.path(), cfg.clone(), restart_driver);
        let restarted_fabric = Arc::new(ExecutionFabricRegistry::new());
        restarted_pool.set_execution_fabric(Arc::clone(&restarted_fabric));
        let restarted_url = spawn_latest_probe_server(
            &cfg,
            tmp.path(),
            Arc::clone(&restarted_engine),
            restarted_pool,
            restarted_fabric,
        )
        .await;
        assert!(matches!(
            restarted_engine.resolve_branch_selector("latest"),
            Err(SessionSelectorError::NotFound(_))
        ));
        let (rs_cold_latest, cold_latest_body) = rest_get_json(
            &client,
            format!("{restarted_url}/v1/sessions/latest/events?since_seq=0&limit=50"),
            &cfg.key,
        )
        .await;
        assert_eq!(
            rs_cold_latest,
            StatusCode::NOT_FOUND,
            "cold rest={cold_latest_body}"
        );
        let mcp_cold_latest = mcp_session_sync_raw(
            &client,
            &restarted_url,
            &cfg.key,
            json!({"session_id": "latest", "activate": false}),
        )
        .await;
        assert_eq!(
            mcp_cold_latest["result"]["isError"],
            json!(true),
            "cold mcp latest must not return child: {mcp_cold_latest}"
        );
        let (rs_cold_child, cold_child_body) = rest_get_json(
            &client,
            format!("{restarted_url}/v1/sessions/{child_sid}/events?since_seq=0&limit=50"),
            &cfg.key,
        )
        .await;
        assert_eq!(
            rs_cold_child,
            StatusCode::OK,
            "cold child={cold_child_body}"
        );
        assert_eq!(cold_child_body["sessionId"], json!(child_sid));

        if let Some(tx) = releases.remove(&1) {
            let _ = tx.send(());
        }
    }

    #[tokio::test]
    async fn wo_03_4_subagent_shutdown_checkpoint_persists_real_time_and_preserves_latest() {
        let mut plane_c = plane_spec("plane_c").with_client_mcp(true);
        plane_c
            .params
            .insert("cwd".to_string(), json!("/remote/plane-c/ws"));
        let mut cfg = MoltenConfig {
            key: "test-key".to_string(),
            execution_planes: vec![plane_spec("local"), plane_c],
            ..Default::default()
        };
        cfg.features.multi_plane = true;
        let tmp = TempDir::new().expect("tempdir");
        let (driver, mut started_rx, mut releases) = MultiGateDriver::new(
            &["sess-sd-parent", "sess-sd-main-x", "sess-sd-sub"],
            &[3, 4],
        );
        let (engine, mcp_pool) = spatiotemporal_03_4_make_engine(tmp.path(), cfg.clone(), driver);
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        mcp_pool.set_execution_fabric(Arc::clone(&fabric));

        // Parent commits turn 1 and binds scope_sd.
        let mut parent_headers = BTreeMap::new();
        parent_headers.insert(MOLTEN_PLANES_HEADER.to_string(), "plane_c".to_string());
        parent_headers.insert(MOLTEN_CLIENT_MCP_HEADER.to_string(), "true".to_string());
        parent_headers.insert("x-session-id".to_string(), "scope_sd".to_string());
        parent_headers.insert(
            MOLTEN_WORKSPACE_HEADER.to_string(),
            "/remote/plane-c/ws".to_string(),
        );
        let seed_msg = json!({"role": "user", "content": "sd parent seed"});
        let (ps1, pb1, _) = wo_03_2_send_chat_with_body(
            &engine,
            parent_headers.clone(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [seed_msg.clone()]
            }),
            ClientAbort::new(),
            "rid-sd-parent-1",
        )
        .await;
        assert_eq!(ps1, StatusCode::OK, "sd parent seed={pb1}");
        assert_eq!(recv_timed(&mut started_rx, "started_rx 1").await, Some(1));
        engine
            .book
            .bind_client_scope_to_session("scope_sd", "sess-sd-parent")
            .expect("bind scope_sd");
        let parent_at_before = engine
            .book
            .resolve_session_selector("sess-sd-parent")
            .expect("sd parent branch")
            .at;
        let parent_fp = text_fp("scope_sd");

        // Independent main session X finishes after parent turn 1.
        tokio::time::sleep(Duration::from_millis(20)).await;
        let mut main_x_headers = BTreeMap::new();
        main_x_headers.insert("x-session-id".to_string(), "main-x-scope".to_string());
        main_x_headers.insert(
            MOLTEN_WORKSPACE_HEADER.to_string(),
            "/other/main-x/ws".to_string(),
        );
        let (xs, xb, xh) = wo_03_2_send_chat_with_body(
            &engine,
            main_x_headers,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "main X"}]
            }),
            ClientAbort::new(),
            "rid-sd-main-x",
        )
        .await;
        assert_eq!(xs, StatusCode::OK, "main_x={xb}");
        assert_eq!(recv_timed(&mut started_rx, "started_rx 2").await, Some(2));
        assert_eq!(
            test_header(&xh, MOLTEN_SESSION_HEADER),
            Some("sess-sd-main-x")
        );
        let main_x_at = engine
            .book
            .resolve_session_selector("sess-sd-main-x")
            .expect("main X branch")
            .at;
        assert!(main_x_at > parent_at_before);

        // Parent turn 2 suspends Agent without producing a new checkpoint.
        let parent_run = {
            let engine = engine.clone();
            tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine,
                    parent_headers,
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [
                            seed_msg,
                            {"role": "assistant", "content": "reply-1"},
                            {"role": "user", "content": "spawn sd subagent"}
                        ]
                    }),
                    ClientAbort::new(),
                    "rid-sd-parent-2",
                )
                .await
            })
        };
        assert_eq!(recv_timed(&mut started_rx, "started_rx 3").await, Some(3));
        let parent_turn = spatiotemporal_03_4_wait_active_turn(&engine, "sess-sd-parent").await;
        let (parent_parked, _parent_parked_rx) = ParkedMcpCall::new(
            Some("req-sd-agent".to_string()),
            "mcp__local__Agent".to_string(),
            json!({"prompt": "sd child"}),
        );
        parent_turn
            .inner
            .lock()
            .unwrap()
            .pending
            .push(parent_parked);
        engine.suspend_turn(&parent_turn);
        parent_turn.inner.lock().unwrap().checkpoint = None;
        let (ps2, _, _) = tokio::time::timeout(Duration::from_secs(2), parent_run)
            .await
            .expect("sd parent suspend timeout")
            .expect("sd parent join");
        assert_eq!(ps2, StatusCode::OK);

        // Subagent detaches with parent's scope_sd, suspends its own tool (recording inner.checkpoint),
        // then server shuts down cleanly before subagent finishes.
        let mut sub_headers = BTreeMap::new();
        sub_headers.insert("x-session-id".to_string(), "scope_sd".to_string());
        let sub_run = {
            let engine = engine.clone();
            tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine,
                    sub_headers,
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [{"role": "user", "content": "sd subagent checkpoint"}]
                    }),
                    ClientAbort::new(),
                    "rid-sd-sub",
                )
                .await
            })
        };
        assert_eq!(recv_timed(&mut started_rx, "started_rx 4").await, Some(4));
        let child_turn = spatiotemporal_03_4_wait_active_turn(&engine, "sess-sd-sub").await;
        let (child_parked, _child_parked_rx) = ParkedMcpCall::new(
            Some("req-sd-read".to_string()),
            "mcp__plane_c__Read".to_string(),
            json!({"file_path": "/remote/plane-c/ws/sd.txt"}),
        );
        child_turn.inner.lock().unwrap().pending.push(child_parked);
        engine.suspend_turn(&child_turn);
        let (cs, cb, ch) = tokio::time::timeout(Duration::from_secs(2), sub_run)
            .await
            .expect("sd child suspend timeout")
            .expect("sd child join");
        assert_eq!(cs, StatusCode::OK, "sd child suspend={cb}");
        assert_eq!(test_header(&ch, MOLTEN_SESSION_HEADER), Some("sess-sd-sub"));
        assert!(child_turn.inner.lock().unwrap().checkpoint.is_some());

        tokio::time::sleep(Duration::from_millis(20)).await;
        let t_sd_before = now_ms();
        await_timed(engine.shutdown("SIGTERM"), "engine shutdown").await;
        let t_sd_after = now_ms();

        // Subagent checkpoint is persisted with real timestamp, no parent fp, and parent untouched.
        let child_branch = engine
            .book
            .resolve_session_selector("sess-sd-sub")
            .expect("sd subagent checkpoint persisted");
        assert!(
            child_branch.at > main_x_at && (t_sd_before..=t_sd_after).contains(&child_branch.at),
            "expected shutdown checkpoint real timestamp > main_x ({main_x_at}) in [{t_sd_before}, {t_sd_after}], got {}",
            child_branch.at
        );
        assert_eq!(child_branch.client_session_fp, None);
        assert_eq!(
            engine
                .book
                .resolve_session_selector("sess-sd-parent")
                .expect("sd parent intact")
                .at,
            parent_at_before
        );
        assert_eq!(
            engine.book.session_id_for_client(&parent_fp),
            Some("sess-sd-parent".to_string())
        );
        assert_eq!(
            engine
                .book
                .grafted_session_for_scope("scope_sd")
                .map(|b| b.session_id),
            Some("sess-sd-parent".to_string())
        );

        // Cold restart: latest stays on X (not child checkpoint, not uncommitted P); explicit child works on both endpoints.
        let reopened = BranchBook::new(tmp.path());
        assert_eq!(
            reopened
                .resolve_session_selector("latest")
                .expect("reopened sd latest")
                .session_id,
            "sess-sd-main-x"
        );
        assert_eq!(
            reopened
                .resolve_session_selector("sess-sd-sub")
                .expect("reopened sd child")
                .at,
            child_branch.at
        );

        let (restart_driver, _, _) = MultiGateDriver::new(&[], &[]);
        let (restarted_engine, restarted_pool) =
            spatiotemporal_03_4_make_engine(tmp.path(), cfg.clone(), restart_driver);
        let restarted_fabric = Arc::new(ExecutionFabricRegistry::new());
        restarted_pool.set_execution_fabric(Arc::clone(&restarted_fabric));
        let restarted_url = spawn_latest_probe_server(
            &cfg,
            tmp.path(),
            Arc::clone(&restarted_engine),
            restarted_pool,
            restarted_fabric,
        )
        .await;
        let client = test_http_client();
        assert_eq!(
            restarted_engine
                .resolve_branch_selector("latest")
                .expect("restarted sd latest")
                .session_id,
            "sess-sd-main-x"
        );
        let mcp_latest = mcp_session_sync_call(
            &client,
            &restarted_url,
            &cfg.key,
            json!({"session_id": "latest", "activate": false}),
        )
        .await;
        assert_eq!(mcp_latest["sessionId"], json!("sess-sd-main-x"));
        let (rs_latest, rest_latest) = rest_get_json(
            &client,
            format!("{restarted_url}/v1/sessions/latest/events?since_seq=0&limit=50"),
            &cfg.key,
        )
        .await;
        assert_eq!(rs_latest, StatusCode::OK);
        assert_eq!(rest_latest["sessionId"], json!("sess-sd-main-x"));

        let mcp_child = mcp_session_sync_call(
            &client,
            &restarted_url,
            &cfg.key,
            json!({"session_id": "sess-sd-sub", "activate": false}),
        )
        .await;
        assert_eq!(mcp_child["sessionId"], json!("sess-sd-sub"));
        let (rs_child_ev, rest_child_ev) = rest_get_json(
            &client,
            format!("{restarted_url}/v1/sessions/sess-sd-sub/events?since_seq=0&limit=50"),
            &cfg.key,
        )
        .await;
        assert_eq!(rs_child_ev, StatusCode::OK);
        assert_eq!(rest_child_ev["sessionId"], json!("sess-sd-sub"));

        for gate in [3, 4] {
            if let Some(tx) = releases.remove(&gate) {
                let _ = tx.send(());
            }
        }
    }

    #[tokio::test]
    async fn wo_03_4_activate_prefers_current_scope_over_newer_global_latest() {
        let (driver, mut started_rx) = ScriptedDriver::new(
            &["sess-act-a", "sess-act-b", "sess-act-c", "sess-act-d"],
            1,
            true,
        );
        let (_tmp, engine, _mcp) = make_wo_03_2_engine(MoltenConfig::default(), driver.clone());

        // Helper closure-style setup for suspended session A and newer unrelated session B.
        let mut hdr_a = BTreeMap::new();
        hdr_a.insert("x-session-id".to_string(), "client-scope-a".to_string());
        let run_a = {
            let engine = engine.clone();
            tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine,
                    hdr_a,
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [{"role": "user", "content": "opening-a"}]
                    }),
                    ClientAbort::new(),
                    "rid-act-a",
                )
                .await
            })
        };
        assert_eq!(recv_timed(&mut started_rx, "started_rx 1").await, Some(1));
        let turn_a = spatiotemporal_03_4_wait_active_turn(&engine, "sess-act-a").await;
        let (park_a, _rx_a) = ParkedMcpCall::new(
            Some("req-a".to_string()),
            "AskUserQuestion".to_string(),
            json!({"question": "a?"}),
        );
        turn_a.inner.lock().unwrap().pending.push(park_a);
        engine.suspend_turn(&turn_a);
        assert_eq!(
            await_timed(run_a, "join a").await.expect("join a").0,
            StatusCode::OK
        );
        engine.book.put(BranchRecord {
            session_id: "sess-act-a".to_string(),
            items: 1,
            turn_items: Some(1),
            v: Some(2),
            chain: chain_of(&fingerprints(&[
                json!({"role": "user", "content": "opening-a"}),
            ]))
            .last()
            .cloned()
            .unwrap_or_default(),
            reply: String::new(),
            usage: None,
            model: "mock-model".to_string(),
            backend: Some("acp".to_string()),
            at: 100,
            instructions_fp: None,
            control_plane_fp: None,
            opening: Some(opening_of(&[
                json!({"role": "user", "content": "opening-a"}),
            ])),
            client_session_fp: Some(text_fp("client-scope-a")),
            kept: None,
            deferred_notices: None,
            archived_at: None,
        });
        engine
            .book
            .bind_client_scope_to_session("graft-scope-a", "sess-act-a")
            .expect("bind graft-scope-a");

        // Create newer unrelated suspended session B.
        driver.blocking_prompt_call.store(2, Ordering::Release);
        let mut hdr_b = BTreeMap::new();
        hdr_b.insert("x-session-id".to_string(), "client-scope-b".to_string());
        let run_b = {
            let engine = engine.clone();
            tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine,
                    hdr_b,
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [{"role": "user", "content": "opening-b"}]
                    }),
                    ClientAbort::new(),
                    "rid-act-b",
                )
                .await
            })
        };
        assert_eq!(recv_timed(&mut started_rx, "started_rx 2").await, Some(2));
        let turn_b = spatiotemporal_03_4_wait_active_turn(&engine, "sess-act-b").await;
        let (park_b, _rx_b) = ParkedMcpCall::new(
            Some("req-b".to_string()),
            "AskUserQuestion".to_string(),
            json!({"question": "b?"}),
        );
        turn_b.inner.lock().unwrap().pending.push(park_b);
        engine.suspend_turn(&turn_b);
        assert_eq!(
            await_timed(run_b, "join b").await.expect("join b").0,
            StatusCode::OK
        );

        // Activate using grafted scope without x-molten-session: must target sess-act-a, not sess-act-b.
        let mut takeover_hdr = BTreeMap::new();
        takeover_hdr.insert(MOLTEN_ACTIVATE_HEADER.to_string(), "true".to_string());
        takeover_hdr.insert(
            MOLTEN_CLIENT_SCOPE_HEADER.to_string(),
            "graft-scope-a".to_string(),
        );
        let (st, bt, ht) = wo_03_2_send_chat_with_body(
            &engine,
            takeover_hdr,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "takeover A"}]
            }),
            ClientAbort::new(),
            "rid-act-takeover-a",
        )
        .await;
        assert_eq!(st, StatusCode::OK, "bt={bt}");
        assert_eq!(test_header(&ht, MOLTEN_SESSION_HEADER), Some("sess-act-a"));
        assert!(
            engine
                .active_turns
                .lock()
                .unwrap()
                .contains_key("sess-act-b"),
            "unrelated global latest session B must remain untouched"
        );
    }

    #[tokio::test]
    async fn wo_03_4_migrate_session_events_across_rebuild_retry_and_backend_switch_and_preserves_on_failure()
     {
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path();
        let mut cfg = MoltenConfig::default();
        cfg.acp.mcp_ready_wait_ms = Some(0);
        cfg.acp.mcp_ready_retries = 0;
        cfg.min_interval_ms = 0;
        cfg.jitter_ms = 0;

        let logger = Arc::new(RequestLogger::new(dir));
        let book = Arc::new(BranchBook::new(dir));
        let task_ledger = Arc::new(TaskLedger::new(dir));
        let context_store = Arc::new(ContextStore::new(dir, None, None, None));
        let trace_recorder = Arc::new(TraceRecorder::from_acp_config(&cfg.acp, dir));
        let mcp_pool = McpPoolManager::new(
            McpPoolManagerConfig {
                dir: dir.to_path_buf(),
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

        let (driver1, _rx1) = ScriptedDriver::new(&["sess-m1"], 0, false);
        let slot1 = BackendSlot::from_named_driver(
            "slot1",
            &cfg,
            dir,
            driver1,
            true,
            Vec::new(),
            None,
            None,
        );
        slot1.set_models(spatiotemporal_03_4_models());
        let (driver2, _rx2) = RecoveryScriptDriver::new(
            &["sess-m2", "sess-m3"],
            vec![
                ScriptedPromptAction::Reply("reply-m2".into()),
                ScriptedPromptAction::Err(DriverError::Rpc(
                    "Error: Session ID 817159ba-401a-403b-8429-12345678502a is already in use."
                        .into(),
                )),
                ScriptedPromptAction::Reply("reply-m3-recovered".into()),
            ],
        );
        let slot2 = BackendSlot::from_named_driver(
            "slot2",
            &cfg,
            dir,
            driver2,
            true,
            Vec::new(),
            None,
            None,
        );
        slot2.set_models(spatiotemporal_03_4_models());
        let engine = TurnEngine::new_with_slots(
            cfg.clone(),
            dir.to_path_buf(),
            vec![slot1, slot2],
            None,
            book.clone(),
            task_ledger,
            context_store,
            Some(mcp_pool),
            trace_recorder,
            logger,
        );

        let m1 = json!({"role": "user", "content": "msg-m1"});
        let (s1, b1, h1) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({"model": "slot1/mock-model", "stream": false, "messages": [m1.clone()]}),
            ClientAbort::new(),
            "rid-m1",
        )
        .await;
        assert_eq!(s1, StatusCode::OK, "b1={b1}");
        assert_eq!(test_header(&h1, MOLTEN_SESSION_HEADER), Some("sess-m1"));
        engine
            .book
            .bind_client_scope_to_session("scope-m", "sess-m1")
            .expect("bind scope-m");

        // Backend switch: slot1 -> slot2 (sess-m1 -> sess-m2).
        let (s2, b2, h2) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({
                "model": "slot2/mock-model",
                "stream": false,
                "messages": [
                    m1.clone(),
                    {"role": "assistant", "content": "reply-1"},
                    {"role": "user", "content": "msg-m2"}
                ]
            }),
            ClientAbort::new(),
            "rid-m2",
        )
        .await;
        assert_eq!(s2, StatusCode::OK, "b2={b2}");
        assert_eq!(test_header(&h2, MOLTEN_SESSION_HEADER), Some("sess-m2"));
        assert_eq!(
            engine
                .book
                .grafted_session_for_scope("scope-m")
                .map(|b| b.session_id),
            Some("sess-m2".to_string())
        );
        let ev2 = engine
            .book
            .sync_session_events("sess-m2", 0, 20)
            .expect("sync m2");
        assert_eq!(ev2.events.len(), 4, "ev2={:?}", ev2.events);
        assert_eq!(
            ev2.events
                .iter()
                .filter(|e| e.kind == SessionEventKind::UserTurn && e.summary == "msg-m2")
                .count(),
            1
        );

        // Retry rebuild: sess-m2 -> sess-m3.
        let (s3, b3, h3) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({
                "model": "slot2/mock-model",
                "stream": false,
                "messages": [
                    m1.clone(),
                    {"role": "assistant", "content": "reply-1"},
                    {"role": "user", "content": "msg-m2"},
                    {"role": "assistant", "content": "reply-m2"},
                    {"role": "user", "content": "msg-m3"}
                ]
            }),
            ClientAbort::new(),
            "rid-m3",
        )
        .await;
        assert_eq!(s3, StatusCode::OK, "b3={b3}");
        assert_eq!(test_header(&h3, MOLTEN_SESSION_HEADER), Some("sess-m3"));
        assert_eq!(
            engine
                .book
                .grafted_session_for_scope("scope-m")
                .map(|b| b.session_id),
            Some("sess-m3".to_string())
        );
        let ev3 = engine
            .book
            .sync_session_events("sess-m3", 0, 20)
            .expect("sync m3");
        assert_eq!(ev3.events.len(), 6, "ev3={:?}", ev3.events);
        assert_eq!(
            ev3.events
                .iter()
                .filter(|e| e.kind == SessionEventKind::UserTurn && e.summary == "msg-m3")
                .count(),
            1
        );
        drop(engine);

        // Cold rebuild: sess-m3 -> sess-m4.
        let (driver_cold, _rx_cold) = ScriptedDriver::new(&["sess-m4"], 0, true);
        let (engine_cold, _mcp_cold) =
            spatiotemporal_03_4_make_engine(dir, cfg.clone(), driver_cold);
        let (s4, b4, h4) = wo_03_2_send_chat_with_body(
            &engine_cold,
            BTreeMap::new(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [
                    m1.clone(),
                    {"role": "assistant", "content": "reply-1"},
                    {"role": "user", "content": "msg-m2"},
                    {"role": "assistant", "content": "reply-m2"},
                    {"role": "user", "content": "msg-m3"},
                    {"role": "assistant", "content": "reply-m3-recovered"},
                    {"role": "user", "content": "msg-m4"}
                ]
            }),
            ClientAbort::new(),
            "rid-m4-cold",
        )
        .await;
        assert_eq!(s4, StatusCode::OK, "b4={b4}");
        assert_eq!(test_header(&h4, MOLTEN_SESSION_HEADER), Some("sess-m4"));
        let ev4 = engine_cold
            .book
            .sync_session_events("sess-m4", 0, 20)
            .expect("sync m4");
        assert_eq!(ev4.events.len(), 8, "ev4={:?}", ev4.events);
        for (idx, ev) in ev4.events.iter().enumerate() {
            assert_eq!(ev.seq, (idx + 1) as u64);
        }
        assert_eq!(
            ev4.events
                .iter()
                .filter(|e| e.kind == SessionEventKind::UserTurn && e.summary == "msg-m4")
                .count(),
            1
        );
        assert_eq!(
            engine_cold
                .book
                .grafted_session_for_scope("scope-m")
                .map(|b| b.session_id),
            Some("sess-m4".to_string())
        );

        // Failure case: inject a SQLite trigger abort on session_events during cold rebuild; old session must survive.
        let tmp_fail = TempDir::new().expect("tempdir fail");
        let dir_fail = tmp_fail.path();
        let (df1, _) = ScriptedDriver::new(&["sess-fail-old"], 0, false);
        let (ef1, _) = spatiotemporal_03_4_make_engine(dir_fail, cfg.clone(), df1);
        let mf1 = json!({"role": "user", "content": "keep-old-event"});
        let (sf1, bf1, _) = wo_03_2_send_chat_with_body(
            &ef1,
            BTreeMap::new(),
            json!({"model": "mock-model", "stream": false, "messages": [mf1.clone()]}),
            ClientAbort::new(),
            "rid-fail-old",
        )
        .await;
        assert_eq!(sf1, StatusCode::OK, "bf1={bf1}");
        ef1.book
            .bind_client_scope_to_session("scope-keep", "sess-fail-old")
            .expect("bind scope-keep");
        drop(ef1);

        let db_path = state_db_path(dir_fail);
        assert!(
            db_path.is_file(),
            "state.db must exist before trigger install"
        );
        let create_trigger = std::process::Command::new("sqlite3")
            .arg(&db_path)
            .arg("CREATE TRIGGER abort_mig BEFORE INSERT ON session_events BEGIN SELECT RAISE(ABORT, 'mig_fail'); END;")
            .status()
            .expect("run sqlite3 to install abort_mig trigger");
        assert!(create_trigger.success(), "sqlite3 create trigger failed");

        let (df2, _) = ScriptedDriver::new(&["sess-fail-new"], 0, true);
        let (ef2, _) = spatiotemporal_03_4_make_engine(dir_fail, cfg, df2);
        let (sf2, bf2, _) = wo_03_2_send_chat_with_body(
            &ef2,
            BTreeMap::new(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [
                    mf1,
                    {"role": "assistant", "content": "reply-1"},
                    {"role": "user", "content": "trigger-cold-rebuild"}
                ]
            }),
            ClientAbort::new(),
            "rid-fail-new",
        )
        .await;
        assert_eq!(sf2, StatusCode::INTERNAL_SERVER_ERROR, "bf2={bf2}");

        let drop_trigger = std::process::Command::new("sqlite3")
            .arg(&db_path)
            .arg("DROP TRIGGER abort_mig;")
            .status()
            .expect("run sqlite3 to drop abort_mig trigger");
        assert!(drop_trigger.success(), "sqlite3 drop trigger failed");
        let reopened = BranchBook::new(dir_fail);
        assert!(
            reopened
                .all()
                .iter()
                .any(|b| b.session_id == "sess-fail-old")
        );
        assert!(
            !reopened
                .all()
                .iter()
                .any(|b| b.session_id == "sess-fail-new")
        );
        let preserved_ev = reopened
            .sync_session_events("sess-fail-old", 0, 20)
            .expect("sync preserved old");
        assert_eq!(preserved_ev.events.len(), 2, "ev={:?}", preserved_ev.events);
        assert_eq!(
            reopened
                .grafted_session_for_scope("scope-keep")
                .map(|b| b.session_id),
            Some("sess-fail-old".to_string())
        );
    }

    #[tokio::test]
    async fn wo_03_4_fabric_session_active_calls_isolates_shared_plane_and_covers_turnless_mcp() {
        let mut plane_c = plane_spec("plane_c").with_client_mcp(true);
        let mut cfg = MoltenConfig {
            execution_planes: vec![plane_spec("local"), plane_c.clone()],
            ..Default::default()
        };
        cfg.features.multi_plane = true;
        plane_c
            .params
            .insert("cwd".to_string(), json!("/remote/plane-c/ws"));
        let (driver, _) = ScriptedDriver::new(&["sess-unused"], 0, false);
        let (_tmp, engine, mcp_pool) = make_wo_03_2_engine(cfg, driver);
        let fabric = mcp_pool.execution_fabric().expect("fabric");
        fabric
            .register_worker(
                "plane_c",
                "w1",
                vec![json!({
                    "name": "Bash",
                    "description": "exec",
                    "inputSchema": {"type": "object"}
                })],
            )
            .expect("register worker");

        mcp_pool.set_session_target_plane("sess-a", Some(plane_c.clone()));
        mcp_pool.set_session_target_plane("sess-b", Some(plane_c));

        let fab_a = fabric.clone();
        let task_a = tokio::spawn(async move {
            fab_a
                .dispatch_tool_call(
                    "plane_c",
                    "sess-a",
                    "Bash",
                    json!({}),
                    Duration::from_secs(2),
                )
                .await
        });
        wo_03_2_wait_until(
            || !fabric.session_active_calls("sess-a").is_empty(),
            "sess-a remote call active",
        )
        .await;

        assert_eq!(
            engine.session_execution_phase("sess-a"),
            SessionExecutionPhase::ExecutingRemote
        );
        assert_eq!(
            engine.session_active_calls("sess-a"),
            vec!["Bash".to_string()]
        );
        // Same-plane idle sibling sess-b must NOT show ExecutingRemote or Bash.
        assert_eq!(
            engine.session_execution_phase("sess-b"),
            SessionExecutionPhase::Idle
        );
        assert!(engine.session_active_calls("sess-b").is_empty());

        // Turnless standalone MCP session without ActiveTurn or plane binding.
        let fab_ext = fabric.clone();
        let task_ext = tokio::spawn(async move {
            fab_ext
                .dispatch_tool_call(
                    "plane_c",
                    "ext-mcp-1",
                    "Bash",
                    json!({}),
                    Duration::from_secs(2),
                )
                .await
        });
        wo_03_2_wait_until(
            || !fabric.session_active_calls("ext-mcp-1").is_empty(),
            "ext-mcp-1 remote call active",
        )
        .await;
        assert_eq!(
            engine.session_execution_phase("ext-mcp-1"),
            SessionExecutionPhase::ExecutingRemote
        );
        assert_eq!(
            engine.session_active_calls("ext-mcp-1"),
            vec!["Bash".to_string()]
        );

        assert!(fabric.unregister_worker("plane_c", "w1"));
        let _ = await_timed(task_a, "task_a").await;
        let _ = await_timed(task_ext, "task_ext").await;
        assert_eq!(
            engine.session_execution_phase("sess-a"),
            SessionExecutionPhase::Idle
        );
        assert_eq!(
            engine.session_execution_phase("ext-mcp-1"),
            SessionExecutionPhase::Idle
        );
        assert!(engine.session_active_calls("sess-a").is_empty());
        assert!(engine.session_active_calls("ext-mcp-1").is_empty());
    }

    #[test]
    fn wo_03_4_backend_cooldowns_persist_in_sqlite_without_json_files() {
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path();
        let cfg = MoltenConfig::default();
        let (driver_a, _) = ScriptedDriver::new(&["cd-a"], 0, false);
        let (driver_b, _) = ScriptedDriver::new(&["cd-b"], 0, false);
        let (driver_c, _) = ScriptedDriver::new(&["cd-c"], 0, false);

        // Cold directory must not materialize state.db or legacy cooldown JSON files on load.
        let primary = BackendSlot::from_named_driver(
            "primary-a",
            &cfg,
            dir,
            driver_a.clone(),
            true,
            Vec::new(),
            None,
            None,
        );
        let secondary_b = BackendSlot::from_named_driver(
            "slot-b",
            &cfg,
            dir,
            driver_b.clone(),
            false,
            Vec::new(),
            None,
            None,
        );
        let secondary_c = BackendSlot::from_named_driver(
            "slot-c",
            &cfg,
            dir,
            driver_c.clone(),
            false,
            Vec::new(),
            None,
            None,
        );
        // Cold directory must not materialize state.db or legacy cooldown JSON files on slot load.
        // Assert before TaskLedger::new(dir), which opens state.db unconditionally.
        assert!(
            !state_db_path(dir).is_file(),
            "loading cooldowns on cold dir must not create state.db"
        );
        let empty_engine = TurnEngine::new_with_slots(
            cfg.clone(),
            dir.to_path_buf(),
            Vec::new(),
            None,
            Arc::new(BranchBook::new(dir)),
            Arc::new(TaskLedger::new(dir)),
            Arc::new(ContextStore::new(dir, None, None, None)),
            None,
            Arc::new(TraceRecorder::from_acp_config(&cfg.acp, dir)),
            Arc::new(RequestLogger::new(dir)),
        );
        assert!(primary.is_cooling_down().is_none());
        assert!(secondary_b.is_cooling_down().is_none());
        assert!(secondary_c.is_cooling_down().is_none());
        assert!(empty_engine.is_cooling_down().is_none());

        primary.cool_down(dir, 120_000, "rate_limited");
        secondary_b.cool_down(dir, 90_000, "unauthorized");

        // No legacy cooldown.json or cooldown-<id>.json files may exist.
        for entry in std::fs::read_dir(dir).expect("read_dir") {
            let name = entry.expect("dir entry").file_name();
            let name = name.to_string_lossy();
            assert!(
                !(name == "cooldown.json"
                    || (name.starts_with("cooldown-") && name.ends_with(".json"))),
                "unexpected legacy cooldown file: {name}"
            );
        }

        let db = StateDb::open(dir).expect("open state.db");
        assert_eq!(
            db.load_backend_cooldown("__primary__")
                .expect("load primary")
                .map(|(_, r, _)| r),
            Some("rate_limited".to_string())
        );
        assert_eq!(
            db.load_backend_cooldown("slot:slot-b")
                .expect("load slot-b")
                .map(|(_, r, _)| r),
            Some("unauthorized".to_string())
        );
        assert!(
            db.load_backend_cooldown("slot:slot-c")
                .expect("load slot-c")
                .is_none()
        );

        // Seed an expired entry and verify cold reload ignores it.
        db.save_backend_cooldown("slot:slot-expired", now_ms() - 1_000, "stale", now_ms())
            .expect("seed expired cooldown");

        let (driver_a2, _) = ScriptedDriver::new(&["cd-a2"], 0, false);
        let (driver_b2, _) = ScriptedDriver::new(&["cd-b2"], 0, false);
        let (driver_c2, _) = ScriptedDriver::new(&["cd-c2"], 0, false);
        let (driver_e2, _) = ScriptedDriver::new(&["cd-e2"], 0, false);
        let primary_reloaded = BackendSlot::from_named_driver(
            "renamed-primary",
            &cfg,
            dir,
            driver_a2,
            true,
            Vec::new(),
            None,
            None,
        );
        let secondary_b_reloaded = BackendSlot::from_named_driver(
            "slot-b",
            &cfg,
            dir,
            driver_b2,
            false,
            Vec::new(),
            None,
            None,
        );
        let secondary_c_reloaded = BackendSlot::from_named_driver(
            "slot-c",
            &cfg,
            dir,
            driver_c2,
            false,
            Vec::new(),
            None,
            None,
        );
        let expired_reloaded = BackendSlot::from_named_driver(
            "slot-expired",
            &cfg,
            dir,
            driver_e2,
            false,
            Vec::new(),
            None,
            None,
        );

        let (rem_p, reason_p) = primary_reloaded
            .is_cooling_down()
            .expect("primary cooldown restored");
        assert!(rem_p > 0 && rem_p <= 120_000, "rem_p={rem_p}");
        assert_eq!(reason_p, "rate_limited");

        let (rem_b, reason_b) = secondary_b_reloaded
            .is_cooling_down()
            .expect("secondary slot-b cooldown restored");
        assert!(rem_b > 0 && rem_b <= 90_000, "rem_b={rem_b}");
        assert_eq!(reason_b, "unauthorized");

        assert!(secondary_c_reloaded.is_cooling_down().is_none());
        assert!(expired_reloaded.is_cooling_down().is_none());

        // TurnEngine fallback cooldown (when backends is empty) also persists in __primary__.
        empty_engine.cool_down(150_000, "forbidden");
        let empty_reloaded = TurnEngine::new_with_slots(
            cfg.clone(),
            dir.to_path_buf(),
            Vec::new(),
            None,
            Arc::new(BranchBook::new(dir)),
            Arc::new(TaskLedger::new(dir)),
            Arc::new(ContextStore::new(dir, None, None, None)),
            None,
            Arc::new(TraceRecorder::from_acp_config(&cfg.acp, dir)),
            Arc::new(RequestLogger::new(dir)),
        );
        let (rem_e, reason_e) = empty_reloaded
            .is_cooling_down()
            .expect("engine fallback cooldown restored");
        assert!(rem_e > 0 && rem_e <= 150_000, "rem_e={rem_e}");
        assert_eq!(reason_e, "forbidden");
        assert!(!dir.join("cooldown.json").exists());
    }

    #[tokio::test]
    async fn wo_03_4_vault_redaction_auto_mounts_persistent_store_across_restart() {
        // Explicit vault_redaction=false must not auto-mount a vault or create vault.key.
        let tmp_off = TempDir::new().expect("tempdir off");
        let dir_off = tmp_off.path();
        let (driver_off, _) = ScriptedDriver::new(&["sess-vault-off"], 0, false);
        let mut cfg_off = MoltenConfig::default();
        cfg_off.features.vault_redaction = false;
        let (engine_off, _) = spatiotemporal_03_4_make_engine(dir_off, cfg_off, driver_off);
        assert!(engine_off.vault_store().is_none());
        assert!(
            !dir_off
                .join(molten_core::vault::VAULT_KEY_FILENAME)
                .exists()
        );

        // Default vault_redaction=true auto-mounts SessionVaultStore::with_state_dir(&dir).
        let tmp = TempDir::new().expect("tempdir on");
        let dir = tmp.path();
        let cfg = MoltenConfig::default();
        assert!(cfg.features.vault_redaction);
        let secret = "sk-persist-vault-0123456789abcdef9999";

        let (driver1, _) = ScriptedDriver::new(&["sess-vault-persist"], 0, false);
        let (engine1, _) = spatiotemporal_03_4_make_engine(dir, cfg.clone(), driver1);
        assert!(engine1.vault_store().is_some());
        let key_path = dir.join(molten_core::vault::VAULT_KEY_FILENAME);
        assert!(key_path.is_file(), "vault.key must be created");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&key_path)
                .expect("vault.key metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600, "vault.key mode must be 0600");
        }

        let (status, body, _) = wo_03_2_send_chat_with_body(
            &engine1,
            BTreeMap::new(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": format!("token {secret}")}]
            }),
            ClientAbort::new(),
            "rid-vault-persist-1",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "body={body}");

        let batch = engine1
            .book
            .sync_session_events("sess-vault-persist", 0, 10)
            .expect("sync vault ledger");
        let summary = &batch.events[0].summary;
        assert!(
            !summary.contains(secret),
            "secret leaked in summary: {summary}"
        );
        let start = summary
            .find("$MOLTEN_VAULT_")
            .expect("vault handle must appear in summary");
        let handle = summary[start..start + "$MOLTEN_VAULT_".len() + 16].to_string();
        drop(engine1);

        let db_path = state_db_path(dir);
        let count_out = std::process::Command::new("sqlite3")
            .arg(&db_path)
            .arg("SELECT COUNT(*) FROM vault_handles WHERE session_id = 'sess-vault-persist';")
            .output()
            .expect("run sqlite3 to count vault_handles");
        assert!(count_out.status.success(), "sqlite3 count failed");
        let handle_count: i64 = String::from_utf8_lossy(&count_out.stdout)
            .trim()
            .parse()
            .expect("parse vault_handles count");
        assert!(handle_count >= 1, "expected persisted vault handle row");

        // Fresh TurnEngine instance must rehydrate historical handles using persisted vault.key + state.db.
        let (driver2, _) = ScriptedDriver::new(&["sess-vault-persist-2"], 0, false);
        let (engine2, _) = spatiotemporal_03_4_make_engine(dir, cfg, driver2);
        let vault2 = engine2
            .vault_store()
            .expect("restarted engine must auto-mount persistent vault");
        let mut payload = json!({"secret": handle});
        assert_eq!(
            vault2.rehydrate_outbound_json("sess-vault-persist", &mut payload),
            1
        );
        assert_eq!(payload["secret"], json!(secret));

        for suffix in ["", "-wal", "-shm"] {
            let db_file = dir.join(format!("state.db{suffix}"));
            if db_file.is_file() {
                let raw = std::fs::read(&db_file).expect("read sqlite bytes");
                assert!(
                    !raw.windows(secret.len()).any(|w| w == secret.as_bytes()),
                    "plaintext secret leaked into {}",
                    db_file.display()
                );
            }
        }
    }

    struct FlexibleTestDriver {
        new_results: Mutex<VecDeque<Result<String, DriverError>>>,
        load_results: Mutex<VecDeque<Result<String, DriverError>>>,
        prompt_results: Mutex<VecDeque<Result<PromptOutcome, DriverError>>>,
        load_calls: Mutex<Vec<String>>,
        new_seq: AtomicUsize,
        prompt_calls: AtomicUsize,
        gates: Mutex<HashMap<usize, tokio::sync::oneshot::Receiver<()>>>,
        started_tx: mpsc::UnboundedSender<usize>,
    }

    impl FlexibleTestDriver {
        fn new(
            new_results: Vec<Result<String, DriverError>>,
            load_results: Vec<Result<String, DriverError>>,
            prompt_results: Vec<Result<PromptOutcome, DriverError>>,
            park_calls: &[usize],
        ) -> (
            Arc<Self>,
            mpsc::UnboundedReceiver<usize>,
            HashMap<usize, tokio::sync::oneshot::Sender<()>>,
        ) {
            let (started_tx, started_rx) = mpsc::unbounded_channel();
            let mut gates = HashMap::new();
            let mut releases = HashMap::new();
            for &idx in park_calls {
                let (tx, rx) = tokio::sync::oneshot::channel();
                gates.insert(idx, rx);
                releases.insert(idx, tx);
            }
            (
                Arc::new(Self {
                    new_results: Mutex::new(new_results.into()),
                    load_results: Mutex::new(load_results.into()),
                    prompt_results: Mutex::new(prompt_results.into()),
                    load_calls: Mutex::new(Vec::new()),
                    new_seq: AtomicUsize::new(0),
                    prompt_calls: AtomicUsize::new(0),
                    gates: Mutex::new(gates),
                    started_tx,
                }),
                started_rx,
                releases,
            )
        }
    }

    impl ReasoningDriver for FlexibleTestDriver {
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
            Box::pin(async move { Ok(spatiotemporal_03_4_models()) })
        }

        fn new_session<'life0, 'async_trait>(
            &'life0 self,
            _opts: SessionOpenOptions,
        ) -> Pin<Box<dyn Future<Output = Result<OpenedSession, DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            let next = self
                .new_results
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| {
                    let seq = self.new_seq.fetch_add(1, Ordering::Relaxed);
                    Ok(format!("sess-flex-{seq}"))
                });
            Box::pin(async move {
                let sid = next?;
                Ok(OpenedSession {
                    session_id: sid,
                    models: spatiotemporal_03_4_models(),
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
            let requested = session_id.to_string();
            self.load_calls.lock().unwrap().push(requested.clone());
            let next = self
                .load_results
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(Ok(requested));
            Box::pin(async move {
                let sid = next?;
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
            let call_idx = self.prompt_calls.fetch_add(1, Ordering::SeqCst) + 1;
            let gate = self.gates.lock().unwrap().remove(&call_idx);
            let outcome = self
                .prompt_results
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| {
                    Ok(PromptOutcome {
                        response: format!("reply-{call_idx}"),
                        stop_reason: Some("end_turn".to_string()),
                        usage: None,
                        image_direct_supported: None,
                    })
                });
            let _ = self.started_tx.send(call_idx);
            Box::pin(async move {
                if let Some(rx) = gate {
                    let _ = rx.await;
                }
                outcome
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

    fn make_wo_03_4_two_slot_engine(
        dir: &std::path::Path,
        mut cfg: MoltenConfig,
        driver1: Arc<dyn ReasoningDriver>,
        driver2: Arc<dyn ReasoningDriver>,
        slot1_fallbacks: Vec<String>,
    ) -> (Arc<TurnEngine>, Arc<McpPoolManager>, Arc<BackendSlot>) {
        cfg.acp.mcp_ready_wait_ms = Some(0);
        cfg.acp.mcp_ready_retries = 0;
        cfg.min_interval_ms = 0;
        cfg.jitter_ms = 0;
        let dir_buf = dir.to_path_buf();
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
        let slot1 = BackendSlot::from_named_driver(
            "slot1",
            &cfg,
            &dir_buf,
            driver1,
            true,
            slot1_fallbacks,
            None,
            None,
        );
        slot1.set_models(spatiotemporal_03_4_models());
        let slot2 = BackendSlot::from_named_driver(
            "slot2",
            &cfg,
            &dir_buf,
            driver2,
            false,
            Vec::new(),
            None,
            None,
        );
        slot2.set_models(spatiotemporal_03_4_models());
        let engine = TurnEngine::new_with_slots(
            cfg,
            dir_buf.clone(),
            vec![slot1.clone(), slot2],
            None,
            book,
            task_ledger,
            context_store,
            Some(mcp_pool.clone()),
            trace_recorder,
            logger,
        );
        engine.set_plane_bindings(Arc::new(SessionPlaneBindings::new(&dir_buf)));
        (engine, mcp_pool, slot1)
    }

    fn make_synthetic_active_turn(
        session_id: &str,
        scope: &str,
        aborted: bool,
        finished: bool,
        suspended: Option<SuspendedState>,
    ) -> Arc<ActiveTurn> {
        Arc::new(ActiveTurn {
            inner: Mutex::new(ActiveTurnInner {
                session_id: session_id.to_string(),
                branch_session_id: Some(session_id.to_string()),
                backend_id: "acp".to_string(),
                scope: scope.to_string(),
                opening: "open".to_string(),
                opening_summary: "open".to_string(),
                client_session_fp: String::new(),
                model: "mock-model".to_string(),
                instructions_fp: String::new(),
                control_plane_fp: String::new(),
                gate_key: format!("attach:{session_id}"),
                gate_token: 1,
                t0: 1,
                sink: None,
                aborted,
                shutting_down: false,
                superseded: false,
                mcp_orphaned: false,
                activation_preempted: false,
                finished,
                sent: false,
                pending: Vec::new(),
                tool_suspended: suspended.is_some(),
                window_timer: None,
                window_deadline_ms: 0,
                suspended,
                interrupt: None,
                checkpoint: None,
                deferred_notices: Vec::new(),
                delivered_notice_ids: HashSet::new(),
                rounds: 0,
                latest_body: json!({}),
                latest_count: 1,
                latest_turn_items: 1,
                latest_chain_tail: String::new(),
                window_tokens: 0,
                thought: String::new(),
                base_log: Map::new(),
            }),
            aborted_flag: AtomicBool::new(aborted),
            done_notify: Notify::new(),
            leg_done_notify: Notify::new(),
        })
    }

    fn run_sqlite3_stmt(db_path: &std::path::Path, sql: &str) {
        let status = std::process::Command::new("sqlite3")
            .arg(db_path)
            .arg(sql)
            .status()
            .expect("run sqlite3");
        assert!(status.success(), "sqlite3 failed for: {sql}");
    }

    #[tokio::test]
    async fn wo_03_4_cold_resume_load_and_rebuild_migrate_busy_and_subagent_parents() {
        for is_rebuild in [false, true] {
            let tmp = TempDir::new().expect("tempdir");
            let tag = if is_rebuild { "rb" } else { "cr" };
            let old_sid = format!("sess-{tag}-old");
            let new_sid = format!("sess-{tag}-new");
            let child_sid = format!("sess-{tag}-child");
            let client_id = format!("client-{tag}-a");
            let scope_b = format!("scope-{tag}-b");
            let load_result = if is_rebuild {
                Err(DriverError::Rpc("session not found".to_string()))
            } else {
                Ok(new_sid.clone())
            };
            let new_results = if is_rebuild {
                vec![Ok(old_sid.clone()), Ok(new_sid.clone())]
            } else {
                vec![Ok(old_sid.clone())]
            };
            let (driver, mut started_rx, mut releases) =
                FlexibleTestDriver::new(new_results, vec![load_result], Vec::new(), &[2]);
            let (engine, mcp_pool) =
                spatiotemporal_03_4_make_engine(tmp.path(), MoltenConfig::default(), driver);

            let mut hdr_a = BTreeMap::new();
            hdr_a.insert("x-session-id".to_string(), client_id.clone());
            let m1 = json!({"role": "user", "content": format!("seed-{tag}")});
            let (s1, b1, h1) = wo_03_2_send_chat_with_body(
                &engine,
                hdr_a.clone(),
                json!({"model": "mock-model", "stream": false, "messages": [m1.clone()]}),
                ClientAbort::new(),
                &format!("rid-{tag}-1"),
            )
            .await;
            assert_eq!(s1, StatusCode::OK, "s1={b1}");
            assert_eq!(
                test_header(&h1, MOLTEN_SESSION_HEADER),
                Some(old_sid.as_str())
            );
            assert_eq!(recv_timed(&mut started_rx, "started_rx 1").await, Some(1));

            engine
                .book
                .bind_client_scope_to_session(&scope_b, &old_sid)
                .expect("bind scope_b");
            // Seed an unrelated branch record for new_sid so the concurrent grafted-scope
            // probe resolves new_sid and must hit check_graft_busy via busy_sessions.
            engine.book.put(BranchRecord {
                session_id: new_sid.clone(),
                items: 1,
                turn_items: Some(1),
                v: Some(2),
                chain: format!("unrelated-chain-{tag}"),
                reply: String::new(),
                usage: None,
                model: "mock-model".to_string(),
                backend: Some("acp".to_string()),
                at: 1,
                instructions_fp: None,
                control_plane_fp: None,
                opening: Some(format!("unrelated-opening-{tag}")),
                client_session_fp: None,
                kept: None,
                deferred_notices: None,
                archived_at: None,
            });
            engine.record_subagent_parent(&child_sid, &old_sid);
            mcp_pool.release_live_session(&old_sid, "test_cold");

            let engine_bg = engine.clone();
            let hdr_a_bg = hdr_a.clone();
            let m1_bg = m1.clone();
            let tag_bg = tag.to_string();
            let run2 = tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine_bg,
                    hdr_a_bg,
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [
                            m1_bg,
                            {"role": "assistant", "content": "reply-1"},
                            {"role": "user", "content": format!("resume-{tag_bg}")}
                        ]
                    }),
                    ClientAbort::new(),
                    &format!("rid-{tag_bg}-2"),
                )
                .await
            });

            assert_eq!(
                tokio::time::timeout(Duration::from_secs(2), started_rx.recv())
                    .await
                    .expect("wait turn 2 start"),
                Some(2)
            );
            {
                let bs = engine.busy_sessions.lock().unwrap();
                assert!(bs.contains(&new_sid), "new sid must be marked busy ({tag})");
                assert!(!bs.contains(&old_sid), "old sid must not stay busy ({tag})");
            }
            {
                let bo = engine.busy_owners.lock().unwrap();
                assert_eq!(
                    bo.get(&new_sid).map(String::as_str),
                    Some(text_fp(&client_id).as_str()),
                    "busy owner must migrate to new sid ({tag})"
                );
                assert!(
                    !bo.contains_key(&old_sid),
                    "old busy owner must be removed ({tag})"
                );
            }
            assert_eq!(
                engine.parent_session_for_subagent(&child_sid),
                Some(new_sid.clone()),
                "child parent pointer must migrate ({tag})"
            );
            assert_eq!(engine.parent_session_for_subagent(&old_sid), None);

            let mut hdr_b = BTreeMap::new();
            hdr_b.insert(MOLTEN_CLIENT_SCOPE_HEADER.to_string(), scope_b.clone());
            let (cb_status, cb_body, _) = wo_03_2_send_chat_with_body(
                &engine,
                hdr_b,
                json!({
                    "model": "mock-model",
                    "stream": false,
                    "messages": [{"role": "user", "content": "concurrent-should-busy"}]
                }),
                ClientAbort::new(),
                &format!("rid-{tag}-concurrent"),
            )
            .await;
            assert_eq!(cb_status, StatusCode::CONFLICT, "tag={tag} body={cb_body}");
            assert_eq!(cb_body["error"]["code"], json!("session_busy"));

            releases.remove(&2).unwrap().send(()).unwrap();
            let (s2, b2, h2) = tokio::time::timeout(Duration::from_secs(2), run2)
                .await
                .expect("turn 2 finish timeout")
                .expect("turn 2 join");
            assert_eq!(s2, StatusCode::OK, "s2={b2}");
            assert_eq!(
                test_header(&h2, MOLTEN_SESSION_HEADER),
                Some(new_sid.as_str())
            );
            assert!(!engine.busy_sessions.lock().unwrap().contains(&new_sid));
            assert!(!engine.busy_owners.lock().unwrap().contains_key(&new_sid));
        }
    }

    #[tokio::test]
    async fn wo_03_4_attach_branch_invalid_selector_returns_400() {
        let (driver, _rx) = ScriptedDriver::new(&["sess-unused"], 0, false);
        let (_tmp, engine, _pool) = make_wo_03_2_engine(MoltenConfig::default(), driver);
        let mut headers = BTreeMap::new();
        headers.insert(MOLTEN_SESSION_HEADER.to_string(), "../bad".to_string());
        let (status, body, _) = wo_03_2_send_chat_with_body(
            &engine,
            headers,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "hi"}]
            }),
            ClientAbort::new(),
            "rid-invalid-sel",
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "body={body}");
        assert_eq!(body["error"]["type"], json!("invalid_request_error"));
        assert!(
            body["error"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("invalid session id"),
            "body={body}"
        );
        assert!(matches!(
            engine.resolve_branch_selector("../bad"),
            Err(SessionSelectorError::InvalidSelector(ref s)) if s == "../bad"
        ));
    }

    #[tokio::test]
    async fn wo_03_4_not_found_hits_suspended_live_turn_resume_and_busy() {
        let (driver, mut started_rx, mut releases) =
            MultiGateDriver::new(&["sess-live-susp"], &[1]);
        let tmp = TempDir::new().expect("tempdir");
        let (engine, _pool) =
            spatiotemporal_03_4_make_engine(tmp.path(), MoltenConfig::default(), driver);

        let engine_bg = engine.clone();
        let first_run = tokio::spawn(async move {
            wo_03_2_send_chat_with_body(
                &engine_bg,
                BTreeMap::new(),
                json!({
                    "model": "mock-model",
                    "stream": false,
                    "messages": [{"role": "user", "content": "start live suspended"}]
                }),
                ClientAbort::new(),
                "rid-live-1",
            )
            .await
        });
        assert_eq!(recv_timed(&mut started_rx, "started_rx 1").await, Some(1));
        let turn = spatiotemporal_03_4_wait_active_turn(&engine, "sess-live-susp").await;
        let (parked, parked_rx) = ParkedMcpCall::new(
            Some("req-live-1".to_string()),
            "AskUserQuestion".to_string(),
            json!({"question": "live?"}),
        );
        let openai_id = parked.openai_id.clone();
        turn.inner.lock().unwrap().pending.push(parked);
        engine.suspend_turn(&turn);
        let (fs, fb, _) = tokio::time::timeout(Duration::from_secs(2), first_run)
            .await
            .expect("first turn suspend timeout")
            .expect("first turn join");
        assert_eq!(fs, StatusCode::OK, "fb={fb}");
        assert!(matches!(
            engine.book.resolve_session_selector("sess-live-susp"),
            Err(SessionSelectorError::NotFound(_))
        ));

        let mut hdr = BTreeMap::new();
        hdr.insert(
            MOLTEN_SESSION_HEADER.to_string(),
            "sess-live-susp".to_string(),
        );
        let (bs, bb, _) = wo_03_2_send_chat_with_body(
            &engine,
            hdr.clone(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "not a tool reply"}]
            }),
            ClientAbort::new(),
            "rid-live-busy",
        )
        .await;
        assert_eq!(bs, StatusCode::CONFLICT, "bb={bb}");
        assert_eq!(bb["error"]["code"], json!("session_busy"));

        let engine_res = engine.clone();
        let resume_run = tokio::spawn(async move {
            wo_03_2_send_chat_with_body(
                &engine_res,
                hdr,
                json!({
                    "model": "mock-model",
                    "stream": false,
                    "messages": [
                        {"role": "user", "content": "start live suspended"},
                        {"role": "assistant", "content": ""},
                        {"role": "tool", "tool_call_id": openai_id, "content": "answered"}
                    ]
                }),
                ClientAbort::new(),
                "rid-live-resume",
            )
            .await
        });
        let parked_resp = tokio::time::timeout(Duration::from_secs(2), parked_rx)
            .await
            .expect("wait parked tool result")
            .expect("parked tool rx");
        assert!(!parked_resp.is_error);
        let parked_text = parked_resp
            .content
            .first()
            .and_then(|c| c.get("text"))
            .and_then(Value::as_str)
            .unwrap_or("");
        assert_eq!(parked_text, "answered");
        if let Some(tx) = releases.remove(&1) {
            let _ = tx.send(());
        }
        let (rs, rb, rh) = tokio::time::timeout(Duration::from_secs(2), resume_run)
            .await
            .expect("resume timeout")
            .expect("resume join");
        assert_eq!(rs, StatusCode::OK, "rb={rb}");
        assert_eq!(
            test_header(&rh, MOLTEN_SESSION_HEADER),
            Some("sess-live-susp")
        );
    }

    #[tokio::test]
    async fn wo_03_4_wait_abort_re_resolves_branch_and_handles_err() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = MoltenConfig {
            abort_wait_ms: 80,
            ..Default::default()
        };
        let (driver, _rx, _rel) = FlexibleTestDriver::new(
            vec![Ok("sess-wa-fresh".to_string())],
            Vec::new(),
            Vec::new(),
            &[],
        );
        let (engine, _pool) = spatiotemporal_03_4_make_engine(tmp.path(), cfg, driver);

        let make_rec = |sid: &str, msg: &str| BranchRecord {
            session_id: sid.to_string(),
            items: 1,
            turn_items: Some(1),
            v: Some(2),
            chain: chain_of(&fingerprints(&[json!({"role": "user", "content": msg})]))
                .last()
                .cloned()
                .unwrap_or_default(),
            reply: String::new(),
            usage: None,
            model: "mock-model".to_string(),
            backend: Some("acp".to_string()),
            at: 100,
            instructions_fp: None,
            control_plane_fp: None,
            opening: Some(opening_of(&[json!({"role": "user", "content": msg})])),
            client_session_fp: None,
            kept: None,
            deferred_notices: None,
            archived_at: None,
        };
        engine.book.put(make_rec("sess-wa-old", "old"));
        engine.book.put(make_rec("sess-wa-new", "new"));
        engine
            .book
            .bind_client_scope_to_session("scope-wa", "sess-wa-old")
            .expect("bind scope-wa");
        let aborted_turn = make_synthetic_active_turn("sess-wa-old", "s1", true, false, None);
        engine
            .active_turns
            .lock()
            .unwrap()
            .insert("sess-wa-old".to_string(), aborted_turn.clone());

        let engine_bg = engine.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(15)).await;
            engine_bg
                .book
                .bind_client_scope_to_session("scope-wa", "sess-wa-new")
                .expect("rebind scope-wa");
            engine_bg.active_turns.lock().unwrap().remove("sess-wa-old");
            aborted_turn.inner.lock().unwrap().finished = true;
            aborted_turn.done_notify.notify_waiters();
        });

        let mut hdr_ok = BTreeMap::new();
        hdr_ok.insert(
            MOLTEN_CLIENT_SCOPE_HEADER.to_string(),
            "scope-wa".to_string(),
        );
        let (s_ok, b_ok, h_ok) = tokio::time::timeout(
            Duration::from_secs(2),
            wo_03_2_send_chat_with_body(
                &engine,
                hdr_ok,
                json!({
                    "model": "mock-model",
                    "stream": false,
                    "messages": [{"role": "user", "content": "after-abort"}]
                }),
                ClientAbort::new(),
                "rid-wa-ok",
            ),
        )
        .await
        .expect("wait_abort re-resolve timeout");
        assert_eq!(s_ok, StatusCode::OK, "b_ok={b_ok}");
        assert_eq!(
            test_header(&h_ok, MOLTEN_SESSION_HEADER),
            Some("sess-wa-new")
        );

        // Second subcase: resolve_branch returns Err(Busy) after abort wait timeout.
        engine.book.put(make_rec("sess-wa-err", "err-old"));
        engine
            .book
            .bind_client_scope_to_session("scope-wa-err", "sess-wa-err")
            .expect("bind scope-wa-err");
        let stuck_turn = make_synthetic_active_turn("sess-wa-err", "s2", true, false, None);
        engine
            .active_turns
            .lock()
            .unwrap()
            .insert("sess-wa-err".to_string(), stuck_turn);

        let engine_busy = engine.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            engine_busy
                .busy_sessions
                .lock()
                .unwrap()
                .insert("sess-wa-err".to_string());
        });

        let mut hdr_err = BTreeMap::new();
        hdr_err.insert(
            MOLTEN_CLIENT_SCOPE_HEADER.to_string(),
            "scope-wa-err".to_string(),
        );
        let t_start = std::time::Instant::now();
        let (s_err, b_err, h_err) = tokio::time::timeout(
            Duration::from_secs(2),
            wo_03_2_send_chat_with_body(
                &engine,
                hdr_err,
                json!({
                    "model": "mock-model",
                    "stream": false,
                    "messages": [{"role": "user", "content": "fallback-after-err"}]
                }),
                ClientAbort::new(),
                "rid-wa-err",
            ),
        )
        .await
        .expect("wait_abort err timeout");
        assert!(t_start.elapsed() < Duration::from_secs(2));
        assert_eq!(s_err, StatusCode::OK, "b_err={b_err}");
        assert_eq!(
            test_header(&h_err, MOLTEN_SESSION_HEADER),
            Some("sess-wa-fresh")
        );
    }

    #[tokio::test]
    async fn wo_03_4_failover_adopt_switched_session_failure_cleans_up_and_preserves_old() {
        // Subcase A: failover during setup (load + rebuild fail with McpNotReady).
        {
            let tmp = TempDir::new().expect("tempdir");
            let db_path = state_db_path(tmp.path());
            let (d1, _rx1, _rel1) = FlexibleTestDriver::new(
                vec![
                    Ok("sess-fos-old".to_string()),
                    Err(DriverError::McpNotReady("new not ready".to_string())),
                ],
                vec![Err(DriverError::McpNotReady("load not ready".to_string()))],
                Vec::new(),
                &[],
            );
            let (d2, _rx2, _rel2) = FlexibleTestDriver::new(
                vec![Ok("sess-fos-new".to_string())],
                Vec::new(),
                Vec::new(),
                &[],
            );
            let (engine, mcp_pool, _) = make_wo_03_4_two_slot_engine(
                tmp.path(),
                MoltenConfig::default(),
                d1,
                d2,
                vec!["slot2".to_string()],
            );
            let m1 = json!({"role": "user", "content": "seed-fos"});
            let (s1, b1, _) = wo_03_2_send_chat_with_body(
                &engine,
                BTreeMap::new(),
                json!({"model": "slot1/mock-model", "stream": false, "messages": [m1.clone()]}),
                ClientAbort::new(),
                "rid-fos-1",
            )
            .await;
            assert_eq!(s1, StatusCode::OK, "b1={b1}");
            mcp_pool.release_live_session("sess-fos-old", "test_cold");
            run_sqlite3_stmt(
                &db_path,
                "CREATE TRIGGER abort_mig BEFORE INSERT ON session_events BEGIN SELECT RAISE(ABORT, 'mig_fail'); END;",
            );
            let (s2, b2, _) = wo_03_2_send_chat_with_body(
                &engine,
                BTreeMap::new(),
                json!({
                    "model": "slot1/mock-model",
                    "stream": false,
                    "messages": [
                        m1,
                        {"role": "assistant", "content": "reply-1"},
                        {"role": "user", "content": "trigger-setup-failover"}
                    ]
                }),
                ClientAbort::new(),
                "rid-fos-2",
            )
            .await;
            assert_eq!(s2, StatusCode::INTERNAL_SERVER_ERROR, "b2={b2}");
            assert!(
                b2["error"]["message"]
                    .as_str()
                    .unwrap_or("")
                    .contains("failed to migrate session events"),
                "b2={b2}"
            );
            let bs_left = engine.busy_sessions.lock().unwrap().clone();
            assert!(bs_left.is_empty(), "failover bs_left={bs_left:?}");
            let bo_left = engine.busy_owners.lock().unwrap().clone();
            assert!(bo_left.is_empty(), "failover bo_left={bo_left:?}");
            let at_left: Vec<String> = engine
                .active_turns
                .lock()
                .unwrap()
                .keys()
                .cloned()
                .collect();
            assert!(at_left.is_empty(), "failover at_left={at_left:?}");
            run_sqlite3_stmt(&db_path, "DROP TRIGGER abort_mig;");
            assert!(
                engine
                    .book
                    .all()
                    .iter()
                    .any(|b| b.session_id == "sess-fos-old")
            );
            assert!(
                !engine
                    .book
                    .all()
                    .iter()
                    .any(|b| b.session_id == "sess-fos-new")
            );
            assert!(
                engine
                    .book
                    .sync_session_events("sess-fos-old", 0, 10)
                    .expect("old events")
                    .events
                    .iter()
                    .any(|e| e.summary == "seed-fos")
            );
        }

        // Subcase B: failover during prompt execution.
        {
            let tmp = TempDir::new().expect("tempdir");
            let db_path = state_db_path(tmp.path());
            let (d1, _rx1, _rel1) = FlexibleTestDriver::new(
                vec![Ok("sess-fop-old".to_string())],
                Vec::new(),
                vec![
                    Ok(PromptOutcome {
                        response: "ok-1".to_string(),
                        stop_reason: Some("end_turn".to_string()),
                        usage: None,
                        image_direct_supported: None,
                    }),
                    Err(DriverError::McpNotReady("prompt not ready".to_string())),
                ],
                &[],
            );
            let (d2, _rx2, _rel2) = FlexibleTestDriver::new(
                vec![Ok("sess-fop-new".to_string())],
                Vec::new(),
                Vec::new(),
                &[],
            );
            let (engine, _mcp_pool, _) = make_wo_03_4_two_slot_engine(
                tmp.path(),
                MoltenConfig::default(),
                d1,
                d2,
                vec!["slot2".to_string()],
            );
            let m1 = json!({"role": "user", "content": "seed-fop"});
            let (s1, b1, _) = wo_03_2_send_chat_with_body(
                &engine,
                BTreeMap::new(),
                json!({"model": "slot1/mock-model", "stream": false, "messages": [m1.clone()]}),
                ClientAbort::new(),
                "rid-fop-1",
            )
            .await;
            assert_eq!(s1, StatusCode::OK, "b1={b1}");
            run_sqlite3_stmt(
                &db_path,
                "CREATE TRIGGER abort_mig BEFORE INSERT ON session_events BEGIN SELECT RAISE(ABORT, 'mig_fail'); END;",
            );
            let (s2, b2, _) = wo_03_2_send_chat_with_body(
                &engine,
                BTreeMap::new(),
                json!({
                    "model": "slot1/mock-model",
                    "stream": false,
                    "messages": [
                        m1,
                        {"role": "assistant", "content": "ok-1"},
                        {"role": "user", "content": "trigger-prompt-failover"}
                    ]
                }),
                ClientAbort::new(),
                "rid-fop-2",
            )
            .await;
            assert_eq!(s2, StatusCode::INTERNAL_SERVER_ERROR, "b2={b2}");
            assert!(
                b2["error"]["message"]
                    .as_str()
                    .unwrap_or("")
                    .contains("failed to migrate session events"),
                "b2={b2}"
            );
            let bs_left = engine.busy_sessions.lock().unwrap().clone();
            assert!(bs_left.is_empty(), "failover bs_left={bs_left:?}");
            let bo_left = engine.busy_owners.lock().unwrap().clone();
            assert!(bo_left.is_empty(), "failover bo_left={bo_left:?}");
            let at_left: Vec<String> = engine
                .active_turns
                .lock()
                .unwrap()
                .keys()
                .cloned()
                .collect();
            assert!(at_left.is_empty(), "failover at_left={at_left:?}");
            run_sqlite3_stmt(&db_path, "DROP TRIGGER abort_mig;");
            assert!(
                engine
                    .book
                    .all()
                    .iter()
                    .any(|b| b.session_id == "sess-fop-old")
            );
            assert!(
                !engine
                    .book
                    .all()
                    .iter()
                    .any(|b| b.session_id == "sess-fop-new")
            );
            assert!(
                engine
                    .book
                    .sync_session_events("sess-fop-old", 0, 10)
                    .expect("old events")
                    .events
                    .iter()
                    .any(|e| e.summary == "seed-fop")
            );
        }
    }

    #[tokio::test]
    async fn wo_03_4_duplicate_same_point_deduplicates_only_matching_user_turn() {
        let tmp = TempDir::new().expect("tempdir");
        let (d1, _rx1, _rel1) = FlexibleTestDriver::new(
            vec![
                Ok("sess-dup-dedup-new".to_string()),
                Ok("sess-dup-diff-new".to_string()),
                Ok("sess-dup-kind-new".to_string()),
            ],
            Vec::new(),
            Vec::new(),
            &[],
        );
        let (d2, _rx2, _rel2) = FlexibleTestDriver::new(
            vec![Ok("sess-dup-switch-new".to_string())],
            Vec::new(),
            Vec::new(),
            &[],
        );
        let (engine, _mcp_pool, _) =
            make_wo_03_4_two_slot_engine(tmp.path(), MoltenConfig::default(), d1, d2, Vec::new());
        let seed_branch = |sid: &str, msg: &str, ev_kind: SessionEventKind, ev_summary: &str| {
            let msgs = vec![json!({"role": "user", "content": msg})];
            engine.book.put(BranchRecord {
                session_id: sid.to_string(),
                items: 1,
                turn_items: Some(1),
                v: Some(2),
                chain: chain_of(&fingerprints(&msgs))
                    .last()
                    .cloned()
                    .unwrap_or_default(),
                reply: String::new(),
                usage: None,
                model: "mock-model".to_string(),
                backend: Some("slot1".to_string()),
                at: 100,
                instructions_fp: None,
                control_plane_fp: None,
                opening: Some(opening_of(&msgs)),
                client_session_fp: None,
                kept: Some(false),
                deferred_notices: None,
                archived_at: None,
            });
            engine.book.append_session_event(
                sid,
                ev_kind,
                None,
                None,
                None,
                None,
                ev_summary.to_string(),
                None,
            );
        };

        // 1. Same backend + same_point + last event is matching UserTurn -> deduplicated (count = 1).
        seed_branch(
            "sess-dup-dedup-old",
            "dup-msg",
            SessionEventKind::UserTurn,
            "dup-msg",
        );
        let mut h1 = BTreeMap::new();
        h1.insert(
            MOLTEN_SESSION_HEADER.to_string(),
            "sess-dup-dedup-old".to_string(),
        );
        let (s1, b1, _) = wo_03_2_send_chat_with_body(
            &engine,
            h1,
            json!({"model": "slot1/mock-model", "stream": false, "messages": [{"role": "user", "content": "dup-msg"}]}),
            ClientAbort::new(),
            "rid-dup-1",
        )
        .await;
        assert_eq!(s1, StatusCode::OK, "b1={b1}");
        let ev1 = engine
            .book
            .sync_session_events("sess-dup-dedup-new", 0, 10)
            .expect("ev1");
        assert_eq!(
            ev1.events
                .iter()
                .filter(|e| e.kind == SessionEventKind::UserTurn && e.summary == "dup-msg")
                .count(),
            1
        );

        // 2. Different summary -> not deduplicated.
        seed_branch(
            "sess-dup-diff-old",
            "dup-diff",
            SessionEventKind::UserTurn,
            "other-msg",
        );
        let mut h2 = BTreeMap::new();
        h2.insert(
            MOLTEN_SESSION_HEADER.to_string(),
            "sess-dup-diff-old".to_string(),
        );
        let (s2, b2, _) = wo_03_2_send_chat_with_body(
            &engine,
            h2,
            json!({"model": "slot1/mock-model", "stream": false, "messages": [{"role": "user", "content": "dup-diff"}]}),
            ClientAbort::new(),
            "rid-dup-2",
        )
        .await;
        assert_eq!(s2, StatusCode::OK, "b2={b2}");
        let ev2 = engine
            .book
            .sync_session_events("sess-dup-diff-new", 0, 10)
            .expect("ev2");
        assert_eq!(
            ev2.events
                .iter()
                .filter(|e| e.kind == SessionEventKind::UserTurn && e.summary == "dup-diff")
                .count(),
            1
        );

        // 3. Matching summary but last event is AssistantTurn -> not deduplicated.
        seed_branch(
            "sess-dup-kind-old",
            "dup-kind",
            SessionEventKind::AssistantTurn,
            "dup-kind",
        );
        let mut h3 = BTreeMap::new();
        h3.insert(
            MOLTEN_SESSION_HEADER.to_string(),
            "sess-dup-kind-old".to_string(),
        );
        let (s3, b3, _) = wo_03_2_send_chat_with_body(
            &engine,
            h3,
            json!({"model": "slot1/mock-model", "stream": false, "messages": [{"role": "user", "content": "dup-kind"}]}),
            ClientAbort::new(),
            "rid-dup-3",
        )
        .await;
        assert_eq!(s3, StatusCode::OK, "b3={b3}");
        let ev3 = engine
            .book
            .sync_session_events("sess-dup-kind-new", 0, 10)
            .expect("ev3");
        assert_eq!(
            ev3.events
                .iter()
                .filter(|e| e.kind == SessionEventKind::UserTurn && e.summary == "dup-kind")
                .count(),
            1
        );

        // 4. Switched backend -> not deduplicated even with matching UserTurn.
        seed_branch(
            "sess-dup-switch-old",
            "dup-sw",
            SessionEventKind::UserTurn,
            "dup-sw",
        );
        let mut h4 = BTreeMap::new();
        h4.insert(
            MOLTEN_SESSION_HEADER.to_string(),
            "sess-dup-switch-old".to_string(),
        );
        let (s4, b4, _) = wo_03_2_send_chat_with_body(
            &engine,
            h4,
            json!({"model": "slot2/mock-model", "stream": false, "messages": [{"role": "user", "content": "dup-sw"}]}),
            ClientAbort::new(),
            "rid-dup-4",
        )
        .await;
        assert_eq!(s4, StatusCode::OK, "b4={b4}");
        let ev4 = engine
            .book
            .sync_session_events("sess-dup-switch-new", 0, 10)
            .expect("ev4");
        assert_eq!(
            ev4.events
                .iter()
                .filter(|e| e.kind == SessionEventKind::UserTurn && e.summary == "dup-sw")
                .count(),
            2
        );
    }

    #[test]
    fn wo_03_4_should_detach_as_subagent_task_notification_branch() {
        let (parked, _rx) = ParkedMcpCall::new(
            Some("req-sub-tn".to_string()),
            "mcp__local__Agent".to_string(),
            json!({"prompt": "work"}),
        );
        let act = make_synthetic_active_turn(
            "sess-tn-parent",
            "scope-tn",
            false,
            false,
            Some(SuspendedState {
                calls: vec![parked],
                payload: Vec::new(),
                usage: json!({}),
                request_turn_items: 0,
                request_chain: "c0".to_string(),
                round: 1,
            }),
        );
        let chain = vec!["other".to_string(), "c1".to_string()];
        let tn_xml = "<task-notification><task-id>t1</task-id><status>completed</status><summary>done</summary></task-notification>";

        assert!(!should_detach_as_subagent(
            &act,
            &[json!({"role": "user", "content": tn_xml})],
            &chain,
            1,
        ));
        assert!(should_detach_as_subagent(
            &act,
            &[json!({"role": "assistant", "content": tn_xml})],
            &chain,
            1,
        ));
        assert!(should_detach_as_subagent(
            &act,
            &[json!({"role": "user", "content": "plain subagent prompt"})],
            &chain,
            1,
        ));
    }

    #[test]
    fn wo_03_4_resolve_inherited_parent_plane_multi_hop_and_bindings_fallback() {
        let (driver, _rx) = ScriptedDriver::new(&[], 0, false);
        let (_tmp, engine, _pool) = make_wo_03_2_engine(MoltenConfig::default(), driver);
        let p_book = plane_spec("plane_book");
        let p_bind = plane_spec("plane_bind");

        engine
            .book
            .set_plane_binding("sess-hop-root", None, std::slice::from_ref(&p_book))
            .expect("bind root plane in book");
        engine.record_subagent_parent("sess-hop-mid", "sess-hop-root");
        engine.record_subagent_parent("sess-hop-leaf", "sess-hop-mid");

        assert_eq!(
            engine
                .resolve_inherited_parent_plane("sess-hop-mid")
                .map(|p| p.id),
            Some("plane_book".to_string())
        );
        assert_eq!(
            engine
                .resolve_inherited_parent_plane("sess-hop-leaf")
                .map(|p| p.id),
            Some("plane_book".to_string())
        );

        engine
            .plane_bindings()
            .set_session_binding("sess-bind-only", std::slice::from_ref(&p_bind))
            .expect("bind plane_bindings fallback");
        assert_eq!(
            engine
                .resolve_inherited_parent_plane("sess-bind-only")
                .map(|p| p.id),
            Some("plane_bind".to_string())
        );

        engine.record_subagent_parent("sess-cyc-a", "sess-cyc-b");
        engine.record_subagent_parent("sess-cyc-b", "sess-cyc-a");
        assert_eq!(engine.resolve_inherited_parent_plane("sess-cyc-a"), None);
    }

    #[tokio::test]
    async fn wo_03_4_adopt_switched_session_updates_subagent_parents_and_client_scope_header() {
        let (driver, _rx) = ScriptedDriver::new(&[], 0, false);
        let (_tmp, engine, _pool) = make_wo_03_2_engine(MoltenConfig::default(), driver);
        let slot = engine.backends[0].clone();
        let model = resolve_model_for_slot(&slot, "mock-model", None).expect("resolve model");
        let body = json!({"model": "mock-model", "messages": [{"role": "user", "content": "hi"}]});
        let cp = control_plane_for(&body, false);
        let turn = build_turn(
            &body,
            &TurnBuildOptions::default(),
            &MediaBudgets {
                max_latest_images: 4,
                max_image_bytes: 1024 * 1024,
                max_turn_media_bytes: 4 * 1024 * 1024,
            },
        )
        .await;
        let (sink, _rx_sink) = TurnSink::new(
            DownstreamProtocol::OpenAiChat,
            false,
            "rid-adopt".to_string(),
            0,
            "mock-model".to_string(),
        );
        let resolved_plane = ResolvedPlaneTarget {
            plane: None,
            source: PlaneRouteSource::GlobalDefault,
            matched_workspace: None,
        };

        let act = make_synthetic_active_turn("sess-ad-old", "scope-ad", false, false, None);
        engine
            .active_turns
            .lock()
            .unwrap()
            .insert("sess-ad-old".to_string(), act.clone());
        engine
            .busy_sessions
            .lock()
            .unwrap()
            .insert("sess-ad-old".to_string());
        engine
            .busy_owners
            .lock()
            .unwrap()
            .insert("sess-ad-old".to_string(), "old-fp".to_string());
        engine
            .opening_summaries
            .lock()
            .unwrap()
            .insert("sess-ad-old".to_string(), "orig-summary".to_string());
        engine.record_subagent_parent("sess-ad-old", "sess-ad-gp");
        engine.record_subagent_parent("sess-ad-child", "sess-ad-old");

        engine
            .adopt_switched_session(
                &act,
                &sink,
                "sess-ad-old",
                &slot,
                &model,
                "sess-ad-new",
                &turn,
                &resolved_plane,
                false,
                None,
                &cp,
                "new-fp",
                "session-rebuild",
            )
            .expect("adopt switched session");

        assert!(
            !engine
                .active_turns
                .lock()
                .unwrap()
                .contains_key("sess-ad-old")
        );
        assert!(
            engine
                .active_turns
                .lock()
                .unwrap()
                .contains_key("sess-ad-new")
        );
        assert!(!engine.busy_sessions.lock().unwrap().contains("sess-ad-old"));
        assert!(engine.busy_sessions.lock().unwrap().contains("sess-ad-new"));
        assert_eq!(
            engine
                .busy_owners
                .lock()
                .unwrap()
                .get("sess-ad-new")
                .map(String::as_str),
            Some("new-fp")
        );
        assert!(
            !engine
                .busy_owners
                .lock()
                .unwrap()
                .contains_key("sess-ad-old")
        );
        assert_eq!(
            engine
                .opening_summaries
                .lock()
                .unwrap()
                .get("sess-ad-new")
                .map(String::as_str),
            Some("orig-summary")
        );
        assert_eq!(
            engine.parent_session_for_subagent("sess-ad-new"),
            Some("sess-ad-gp".to_string())
        );
        assert_eq!(
            engine.parent_session_for_subagent("sess-ad-child"),
            Some("sess-ad-new".to_string())
        );
        assert_eq!(engine.parent_session_for_subagent("sess-ad-old"), None);

        // No self-loop when old session's parent equals the new session ID.
        let act2 = make_synthetic_active_turn("sess-ad-old2", "scope-ad2", false, false, None);
        engine.record_subagent_parent("sess-ad-old2", "sess-ad-new2");
        engine
            .adopt_switched_session(
                &act2,
                &sink,
                "sess-ad-old2",
                &slot,
                &model,
                "sess-ad-new2",
                &turn,
                &resolved_plane,
                false,
                None,
                &cp,
                "",
                "session-rebuild",
            )
            .expect("adopt switched session self-loop guard");
        assert_eq!(engine.parent_session_for_subagent("sess-ad-new2"), None);

        // x-molten-client-scope header takes priority (with trim) over client_sess.
        let mk_branch = |sid: &str| BranchRecord {
            session_id: sid.to_string(),
            items: 1,
            turn_items: Some(1),
            v: Some(2),
            chain: "c".to_string(),
            reply: String::new(),
            usage: None,
            model: "mock-model".to_string(),
            backend: Some("acp".to_string()),
            at: 1,
            instructions_fp: None,
            control_plane_fp: None,
            opening: None,
            client_session_fp: None,
            kept: None,
            deferred_notices: None,
            archived_at: None,
        };
        engine.book.put(mk_branch("sess-hdr-target"));
        engine.book.put(mk_branch("sess-client-target"));
        engine
            .book
            .bind_client_scope_to_session("hdr-scope", "sess-hdr-target")
            .expect("bind hdr-scope");
        engine
            .book
            .bind_client_scope_to_session("client-fallback", "sess-client-target")
            .expect("bind client-fallback");
        let mut headers = BTreeMap::new();
        headers.insert(
            MOLTEN_CLIENT_SCOPE_HEADER.to_string(),
            "  hdr-scope  ".to_string(),
        );
        let (matched_scope, matched_rec) = engine
            .lookup_grafted_branch(&headers, "client-fallback", "", "", "")
            .expect("header graft match");
        assert_eq!(matched_scope, "hdr-scope");
        assert_eq!(matched_rec.session_id, "sess-hdr-target");

        let (fallback_scope, fallback_rec) = engine
            .lookup_grafted_branch(&BTreeMap::new(), "client-fallback", "", "", "")
            .expect("fallback graft match");
        assert_eq!(fallback_scope, "client-fallback");
        assert_eq!(fallback_rec.session_id, "sess-client-target");
    }

    struct CancelHookDriver {
        new_results: Mutex<VecDeque<Result<String, DriverError>>>,
        load_results: Mutex<VecDeque<Result<String, DriverError>>>,
        new_seq: AtomicUsize,
        on_cancel: Mutex<Option<Box<dyn Fn(&str) + Send + Sync>>>,
    }

    impl CancelHookDriver {
        fn new(
            new_results: Vec<Result<String, DriverError>>,
            load_results: Vec<Result<String, DriverError>>,
        ) -> Arc<Self> {
            Arc::new(Self {
                new_results: Mutex::new(new_results.into()),
                load_results: Mutex::new(load_results.into()),
                new_seq: AtomicUsize::new(0),
                on_cancel: Mutex::new(None),
            })
        }
    }

    impl ReasoningDriver for CancelHookDriver {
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
            Box::pin(async move { Ok(spatiotemporal_03_4_models()) })
        }

        fn new_session<'life0, 'async_trait>(
            &'life0 self,
            _opts: SessionOpenOptions,
        ) -> Pin<Box<dyn Future<Output = Result<OpenedSession, DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            let next = self
                .new_results
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| {
                    let seq = self.new_seq.fetch_add(1, Ordering::Relaxed);
                    Ok(format!("sess-ch-{seq}"))
                });
            Box::pin(async move {
                let sid = next?;
                Ok(OpenedSession {
                    session_id: sid,
                    models: spatiotemporal_03_4_models(),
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
            let requested = session_id.to_string();
            let next = self
                .load_results
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(Ok(requested));
            Box::pin(async move {
                let sid = next?;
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
                    response: "cancel-hook-reply".to_string(),
                    stop_reason: Some("end_turn".to_string()),
                    usage: None,
                    image_direct_supported: None,
                })
            })
        }

        fn cancel(&self, session_id: &str) {
            if let Some(hook) = self.on_cancel.lock().unwrap().as_ref() {
                hook(session_id);
            }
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

    fn make_branch_for_test(
        sid: &str,
        backend: &str,
        items: usize,
        turn_items: usize,
        chain: String,
        at: i64,
    ) -> BranchRecord {
        BranchRecord {
            session_id: sid.to_string(),
            items,
            turn_items: Some(turn_items),
            v: Some(2),
            chain,
            reply: String::new(),
            usage: None,
            model: "mock-model".to_string(),
            backend: Some(backend.to_string()),
            at,
            instructions_fp: None,
            control_plane_fp: None,
            opening: None,
            client_session_fp: None,
            kept: None,
            deferred_notices: None,
            archived_at: None,
        }
    }

    #[test]
    fn wo_03_4_summary_truncation_exact_boundary_and_vault_none() {
        let (driver, _rx) = ScriptedDriver::new(&[], 0, false);
        let mut cfg = MoltenConfig::default();
        cfg.features.vault_redaction = false;
        let (_tmp, engine, _pool) = make_wo_03_2_engine(cfg, driver);
        assert!(engine.vault_store().is_none());

        let exact = "a".repeat(240);
        assert_eq!(engine.scrub_and_truncate_summary("s", "t", &exact), exact);

        let over = "a".repeat(241);
        let truncated = engine.scrub_and_truncate_summary("s", "t", &over);
        assert_eq!(truncated.chars().count(), 240);
        assert!(truncated.ends_with('\u{2026}'));
        assert_eq!(&truncated[..239], "a".repeat(239).as_str());

        assert_eq!(
            engine.scrub_and_truncate_summary("s", "t", "  line1 \n\n  line2  "),
            "line1 line2"
        );
    }

    #[test]
    fn wo_03_4_synthesize_full_body_zero_prefix_attach_toggle() {
        let prior = vec![
            json!({"role": "user", "content": "prior-u"}),
            json!({"role": "assistant", "content": "prior-a"}),
        ];
        let body = json!({
            "messages": [
                {"role": "user", "content": "next-u1"},
                {"role": "user", "content": "next-u2"}
            ]
        });

        let attached = synthesize_full_body_from_transcript(&body, &prior, true);
        let attached_msgs = attached["messages"].as_array().expect("attached messages");
        assert_eq!(attached_msgs.len(), 4);
        assert_eq!(attached_msgs[0]["content"], json!("prior-u"));
        assert_eq!(attached_msgs[2]["content"], json!("next-u1"));

        let unchanged = synthesize_full_body_from_transcript(&body, &prior, false);
        let unchanged_msgs = unchanged["messages"]
            .as_array()
            .expect("unchanged messages");
        assert_eq!(unchanged_msgs.len(), 2);
        assert_eq!(unchanged_msgs[0]["content"], json!("next-u1"));
    }

    #[test]
    fn wo_03_4_active_turn_selector_filters_subagent_and_matches_unique_prefix() {
        let (driver, _rx) = ScriptedDriver::new(&[], 0, false);
        let (_tmp, engine, _pool) = make_wo_03_2_engine(MoltenConfig::default(), driver);

        let main_turn = make_synthetic_active_turn("sess-main-lo", "sc-m", false, false, None);
        main_turn.inner.lock().unwrap().t0 = 10;
        let sub_turn = make_synthetic_active_turn("sess-sub-hi", "sc-s", false, false, None);
        sub_turn.inner.lock().unwrap().t0 = 9999;
        engine.record_subagent_parent("sess-sub-hi", "sess-main-lo");

        let pfx_a = make_synthetic_active_turn("pfx-alpha", "sc-a", false, false, None);
        let pfx_b = make_synthetic_active_turn("pfx-beta", "sc-b", false, false, None);
        let uniq = make_synthetic_active_turn("uniq-one", "sc-u", false, false, None);
        {
            let mut at = engine.active_turns.lock().unwrap();
            at.insert("sess-main-lo".to_string(), main_turn);
            at.insert("sess-sub-hi".to_string(), sub_turn);
            at.insert("pfx-alpha".to_string(), pfx_a);
            at.insert("pfx-beta".to_string(), pfx_b);
            at.insert("uniq-one".to_string(), uniq);
        }

        assert_eq!(
            engine
                .find_active_turn_for_selector("latest")
                .map(|(k, _)| k),
            Some("sess-main-lo".to_string())
        );
        assert_eq!(
            engine
                .find_active_turn_for_selector("uniq-")
                .map(|(k, _)| k),
            Some("uniq-one".to_string())
        );
        assert!(engine.find_active_turn_for_selector("pfx-").is_none());
        assert!(engine.find_active_turn_for_selector("miss-").is_none());
    }

    #[test]
    fn wo_03_4_inherited_plane_none_break_and_params_workspace_fallback() {
        let (driver, _rx) = ScriptedDriver::new(&[], 0, false);
        let (_tmp, engine, _pool) = make_wo_03_2_engine(MoltenConfig::default(), driver);

        engine.record_subagent_parent("sess-orphan-sub", "sess-orphan-root");
        assert_eq!(
            engine.resolve_inherited_parent_plane("sess-orphan-sub"),
            None
        );
        assert_eq!(
            engine.resolve_inherited_parent_plane("sess-orphan-root"),
            None
        );

        let mut spec = plane_spec("p_ws").with_client_mcp(true);
        spec.params
            .insert("cwd".to_string(), json!("/ws/from/params"));
        assert_eq!(
            engine.separated_plane_workspace_dir(Some(&spec)),
            Some("/ws/from/params".to_string())
        );

        let empty_spec = plane_spec("p_empty").with_client_mcp(true);
        assert_eq!(
            engine.separated_plane_workspace_dir(Some(&empty_spec)),
            None
        );
    }

    #[test]
    fn wo_03_4_session_remote_active_calls_without_mcp_pool_returns_empty() {
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path().to_path_buf();
        let cfg = MoltenConfig::default();
        let (driver, _rx) = ScriptedDriver::new(&[], 0, false);
        let slot =
            BackendSlot::from_named_driver("acp", &cfg, &dir, driver, true, Vec::new(), None, None);
        let engine = TurnEngine::new_with_slots(
            cfg,
            dir.clone(),
            vec![slot],
            None,
            Arc::new(BranchBook::new(&dir)),
            Arc::new(TaskLedger::new(&dir)),
            Arc::new(ContextStore::new(&dir, None, None, None)),
            None,
            Arc::new(TraceRecorder::from_acp_config(
                &MoltenConfig::default().acp,
                &dir,
            )),
            Arc::new(RequestLogger::new(&dir)),
        );
        assert!(engine.session_remote_active_calls("any-sess").is_empty());
    }

    #[tokio::test]
    async fn wo_03_4_ledger_parent_session_hook_and_shutdown_client_fp() {
        let tmp = TempDir::new().expect("tempdir");
        let (driver, _rx) = ScriptedDriver::new(&[], 0, false);
        let (engine, _pool) = spatiotemporal_03_4_make_engine(
            tmp.path(),
            MoltenConfig {
                shutdown_drain_ms: 0,
                ..Default::default()
            },
            driver,
        );

        engine.record_subagent_parent("sess-sd-sub", "sess-sd-main");
        assert_eq!(
            <TurnEngine as TurnPoolHooks>::ledger_parent_session(&engine, "sess-sd-sub"),
            Some("sess-sd-main".to_string())
        );
        assert_eq!(
            <TurnEngine as TurnPoolHooks>::ledger_parent_session(&engine, "sess-sd-main"),
            None
        );

        let main_turn = make_synthetic_active_turn("sess-sd-main", "sc-sd-m", false, false, None);
        {
            let mut inner = main_turn.inner.lock().unwrap();
            inner.sent = true;
            inner.client_session_fp = "fp-main".to_string();
            inner.checkpoint = Some(CheckpointState {
                items: 1,
                turn_items: 1,
                chain: "c-main".to_string(),
            });
        }
        let sub_turn = make_synthetic_active_turn("sess-sd-sub", "sc-sd-s", false, false, None);
        {
            let mut inner = sub_turn.inner.lock().unwrap();
            inner.sent = true;
            inner.client_session_fp = "fp-sub".to_string();
            inner.checkpoint = Some(CheckpointState {
                items: 1,
                turn_items: 1,
                chain: "c-sub".to_string(),
            });
        }
        {
            let mut at = engine.active_turns.lock().unwrap();
            at.insert("sess-sd-main".to_string(), main_turn);
            at.insert("sess-sd-sub".to_string(), sub_turn);
        }

        engine.shutdown("SIGTERM").await;
        let all = engine.book.all();
        let main_rec = all
            .iter()
            .find(|b| b.session_id == "sess-sd-main")
            .expect("main checkpoint persisted");
        assert_eq!(main_rec.client_session_fp.as_deref(), Some("fp-main"));
        let sub_rec = all
            .iter()
            .find(|b| b.session_id == "sess-sd-sub")
            .expect("sub checkpoint persisted");
        assert_eq!(sub_rec.client_session_fp, None);
    }

    fn drain_test_turn(session_id: &str, suspended: bool) -> Arc<ActiveTurn> {
        let suspended_state = suspended.then(|| SuspendedState {
            calls: Vec::new(),
            payload: Vec::new(),
            usage: json!({}),
            request_turn_items: 1,
            request_chain: "c".to_string(),
            round: 1,
        });
        let turn =
            make_synthetic_active_turn(session_id, "sc-drain", false, false, suspended_state);
        {
            let mut inner = turn.inner.lock().unwrap();
            inner.sent = true;
            inner.checkpoint = Some(CheckpointState {
                items: 1,
                turn_items: 1,
                chain: "c".to_string(),
            });
        }
        turn
    }

    #[tokio::test]
    async fn shutdown_drain_skips_wait_for_tool_suspended_turn_and_checkpoints_it() {
        let tmp = TempDir::new().expect("tempdir");
        let (driver, _rx) = ScriptedDriver::new(&[], 0, false);
        let (engine, _pool) =
            spatiotemporal_03_4_make_engine(tmp.path(), MoltenConfig::default(), driver);
        engine.active_turns.lock().unwrap().insert(
            "sess-drain-susp".into(),
            drain_test_turn("sess-drain-susp", true),
        );

        let t0 = std::time::Instant::now();
        engine.shutdown("SIGTERM").await;
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "suspended turn must not be waited on"
        );
        assert!(engine.is_shutting_down());
        assert!(
            engine
                .book
                .all()
                .iter()
                .any(|b| b.session_id == "sess-drain-susp"),
            "suspended turn checkpoint persisted for cold replay"
        );
    }

    #[tokio::test]
    async fn shutdown_drain_waits_for_in_flight_turn_until_it_finishes() {
        let tmp = TempDir::new().expect("tempdir");
        let (driver, _rx) = ScriptedDriver::new(&[], 0, false);
        let (engine, _pool) =
            spatiotemporal_03_4_make_engine(tmp.path(), MoltenConfig::default(), driver);
        let turn = drain_test_turn("sess-drain-busy", false);
        engine
            .active_turns
            .lock()
            .unwrap()
            .insert("sess-drain-busy".into(), turn.clone());

        let finisher = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            turn.inner.lock().unwrap().finished = true;
        });
        let t0 = std::time::Instant::now();
        engine.shutdown("SIGTERM").await;
        finisher.await.unwrap();
        let waited = t0.elapsed();
        assert!(
            waited >= Duration::from_millis(250),
            "must poll until the turn finished: {waited:?}"
        );
        assert!(
            waited < Duration::from_secs(3),
            "must not run to the drain deadline: {waited:?}"
        );
    }

    #[tokio::test]
    async fn shutdown_drain_times_out_then_aborts_in_flight_turn() {
        let tmp = TempDir::new().expect("tempdir");
        let (driver, _rx) = ScriptedDriver::new(&[], 0, false);
        let cfg = MoltenConfig {
            shutdown_drain_ms: 300,
            ..Default::default()
        };
        let (engine, _pool) = spatiotemporal_03_4_make_engine(tmp.path(), cfg, driver);
        let turn = drain_test_turn("sess-drain-stuck", false);
        engine
            .active_turns
            .lock()
            .unwrap()
            .insert("sess-drain-stuck".into(), turn.clone());

        let t0 = std::time::Instant::now();
        engine.shutdown("SIGTERM").await;
        assert!(t0.elapsed() >= Duration::from_millis(300));
        assert!(turn.inner.lock().unwrap().shutting_down);
        assert!(
            engine
                .book
                .all()
                .iter()
                .any(|b| b.session_id == "sess-drain-stuck")
        );
    }

    #[tokio::test]
    async fn shutdown_drain_force_signal_skips_the_wait() {
        let tmp = TempDir::new().expect("tempdir");
        let (driver, _rx) = ScriptedDriver::new(&[], 0, false);
        let (engine, _pool) =
            spatiotemporal_03_4_make_engine(tmp.path(), MoltenConfig::default(), driver);
        engine.active_turns.lock().unwrap().insert(
            "sess-drain-force".into(),
            drain_test_turn("sess-drain-force", false),
        );

        let forcer = engine.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            forcer.force_shutdown();
        });
        let t0 = std::time::Instant::now();
        engine.shutdown("SIGTERM").await;
        assert!(t0.elapsed() < Duration::from_secs(3));
    }

    #[tokio::test]
    async fn wo_03_4_session_execution_phase_aggregates_remote_child_and_dedups_calls() {
        let mut plane_c = plane_spec("plane_c").with_client_mcp(true);
        plane_c
            .params
            .insert("cwd".to_string(), json!("/remote/agg-ws"));
        let mut cfg = MoltenConfig {
            execution_planes: vec![plane_spec("local"), plane_c.clone()],
            ..Default::default()
        };
        cfg.features.multi_plane = true;
        let (driver, _rx) = ScriptedDriver::new(&["sess-unused"], 0, false);
        let (_tmp, engine, mcp_pool) = make_wo_03_2_engine(cfg, driver);
        let fabric = mcp_pool.execution_fabric().expect("fabric");
        fabric
            .register_worker(
                "plane_c",
                "w1",
                vec![
                    json!({"name": "Read", "description": "r", "inputSchema": {"type": "object"}}),
                    json!({"name": "Write", "description": "w", "inputSchema": {"type": "object"}}),
                ],
            )
            .expect("register worker");

        engine.record_subagent_parent("sess-agg-child", "sess-agg-parent");
        mcp_pool.set_session_target_plane("sess-agg-child", Some(plane_c));

        let fab_r = fabric.clone();
        let task_r = tokio::spawn(async move {
            fab_r
                .dispatch_tool_call(
                    "plane_c",
                    "sess-agg-child",
                    "Read",
                    json!({}),
                    Duration::from_secs(2),
                )
                .await
        });
        let fab_w = fabric.clone();
        let task_w = tokio::spawn(async move {
            fab_w
                .dispatch_tool_call(
                    "plane_c",
                    "sess-agg-child",
                    "Write",
                    json!({}),
                    Duration::from_secs(2),
                )
                .await
        });

        wo_03_2_wait_until(
            || fabric.session_active_calls("sess-agg-child").len() == 2,
            "child remote calls active",
        )
        .await;
        assert_eq!(
            engine.session_execution_phase("sess-agg-parent"),
            SessionExecutionPhase::ExecutingRemote
        );
        let remote_calls = engine.session_active_calls("sess-agg-parent");
        assert_eq!(remote_calls.len(), 2, "remote_calls={remote_calls:?}");
        assert!(remote_calls.iter().any(|c| c == "Read"));
        assert!(remote_calls.iter().any(|c| c == "Write"));

        assert!(fabric.unregister_worker("plane_c", "w1"));
        let _ = await_timed(task_r, "task_r").await;
        let _ = await_timed(task_w, "task_w").await;

        let (susp_a1, _rx_a1) =
            ParkedMcpCall::new(Some("r-a1".to_string()), "Alpha".to_string(), json!({}));
        let (susp_b, _rx_b) =
            ParkedMcpCall::new(Some("r-b".to_string()), "Beta".to_string(), json!({}));
        let (susp_a2, _rx_a2) =
            ParkedMcpCall::new(Some("r-a2".to_string()), "Alpha".to_string(), json!({}));
        let (pend_g1, _rx_g1) =
            ParkedMcpCall::new(Some("r-g1".to_string()), "Gamma".to_string(), json!({}));
        let (pend_d, _rx_d) =
            ParkedMcpCall::new(Some("r-d".to_string()), "Delta".to_string(), json!({}));
        let (pend_g2, _rx_g2) =
            ParkedMcpCall::new(Some("r-g2".to_string()), "Gamma".to_string(), json!({}));
        let dedup_turn = make_synthetic_active_turn(
            "sess-dedup-turn",
            "sc-dedup",
            false,
            false,
            Some(SuspendedState {
                calls: vec![susp_a1, susp_b, susp_a2],
                payload: Vec::new(),
                usage: json!({}),
                request_turn_items: 1,
                request_chain: "c".to_string(),
                round: 1,
            }),
        );
        dedup_turn
            .inner
            .lock()
            .unwrap()
            .pending
            .extend([pend_g1, pend_d, pend_g2]);
        engine
            .active_turns
            .lock()
            .unwrap()
            .insert("sess-dedup-turn".to_string(), dedup_turn);
        assert_eq!(
            engine.session_active_calls("sess-dedup-turn"),
            vec![
                "Alpha".to_string(),
                "Beta".to_string(),
                "Gamma".to_string(),
                "Delta".to_string()
            ]
        );
    }

    #[tokio::test]
    async fn wo_03_4_activate_poisoned_busy_defaults_false_and_dialogue_count_boundary() {
        // Subcase A: poisoned busy_sessions lock must default is_busy to false during activate resolve.
        {
            let tmp = TempDir::new().expect("tempdir");
            let (driver, _rx, _rel) = FlexibleTestDriver::new(
                vec![Ok("sess-poison-fresh".to_string())],
                vec![Ok("sess-poison-match".to_string())],
                Vec::new(),
                &[],
            );
            let (engine, _pool) =
                spatiotemporal_03_4_make_engine(tmp.path(), MoltenConfig::default(), driver);
            let msg = json!({"role": "user", "content": "poison-open"});
            let match_chain = chain_of(&fingerprints(std::slice::from_ref(&msg)))
                .last()
                .cloned()
                .unwrap_or_default();
            // Keep the exact-matching turn replayable so same_point returns sess-poison-match
            // instead of superseding it into a fresh session.
            let mut match_branch =
                make_branch_for_test("sess-poison-match", "acp", 1, 1, match_chain, 100);
            match_branch.kept = Some(true);
            match_branch.reply = "kept-poison".to_string();
            engine.book.put(match_branch);
            engine.book.put(make_branch_for_test(
                "sess-poison-other",
                "acp",
                1,
                1,
                "unrelated-chain".to_string(),
                999,
            ));
            let eng_p = engine.clone();
            let _ = std::thread::spawn(move || {
                let _guard = eng_p.busy_sessions.lock().unwrap();
                panic!("poison busy_sessions");
            })
            .join();
            assert!(engine.busy_sessions.lock().is_err());

            let mut hdr = BTreeMap::new();
            hdr.insert(MOLTEN_ACTIVATE_HEADER.to_string(), "true".to_string());
            hdr.insert("x-session-id".to_string(), "client-poison".to_string());
            let (st, body, resp_hdr) = wo_03_2_send_chat_with_body(
                &engine,
                hdr,
                json!({"model": "mock-model", "stream": false, "messages": [msg]}),
                ClientAbort::new(),
                "rid-poison-act",
            )
            .await;
            assert_eq!(st, StatusCode::OK, "body={body}");
            assert_eq!(
                test_header(&resp_hdr, MOLTEN_SESSION_HEADER),
                Some("sess-poison-match")
            );
        }

        // Subcase B (EB-06): implicit activate without target or history match never preempts unrelated latest.
        {
            let tmp = TempDir::new().expect("tempdir");
            let (driver, _rx, _rel) = FlexibleTestDriver::new(
                vec![
                    Ok("sess-boundary-fresh-1".to_string()),
                    Ok("sess-boundary-fresh-2".to_string()),
                ],
                vec![Ok("sess-boundary-latest".to_string())],
                Vec::new(),
                &[],
            );
            let (engine, _pool) =
                spatiotemporal_03_4_make_engine(tmp.path(), MoltenConfig::default(), driver);
            engine.book.put(make_branch_for_test(
                "sess-boundary-latest",
                "acp",
                1,
                1,
                "unrelated-latest".to_string(),
                500,
            ));

            let mut hdr1 = BTreeMap::new();
            hdr1.insert(MOLTEN_ACTIVATE_HEADER.to_string(), "true".to_string());
            let (s1, b1, h1) = wo_03_2_send_chat_with_body(
                &engine,
                hdr1,
                json!({
                    "model": "mock-model",
                    "stream": false,
                    "messages": [{"role": "user", "content": "act-bound-one"}]
                }),
                ClientAbort::new(),
                "rid-act-bound-1",
            )
            .await;
            assert_eq!(s1, StatusCode::OK, "b1={b1}");
            assert_eq!(
                test_header(&h1, MOLTEN_SESSION_HEADER),
                Some("sess-boundary-fresh-1")
            );

            let mut hdr2 = BTreeMap::new();
            hdr2.insert(MOLTEN_ACTIVATE_HEADER.to_string(), "true".to_string());
            let (s2, b2, h2) = wo_03_2_send_chat_with_body(
                &engine,
                hdr2,
                json!({
                    "model": "mock-model",
                    "stream": false,
                    "messages": [
                        {"role": "user", "content": "act-three-1"},
                        {"role": "assistant", "content": "a1"},
                        {"role": "user", "content": "act-three-2"}
                    ]
                }),
                ClientAbort::new(),
                "rid-act-bound-3",
            )
            .await;
            assert_eq!(s2, StatusCode::OK, "b2={b2}");
            assert_eq!(
                test_header(&h2, MOLTEN_SESSION_HEADER),
                Some("sess-boundary-fresh-2")
            );
        }
    }

    #[tokio::test]
    async fn wo_03_4_detach_masks_exact_parent_and_graft_vs_exact_precedence() {
        // Subcase A: detached_parent_sid masks exact match on parent session.
        {
            let tmp = TempDir::new().expect("tempdir");
            let (driver, _rx, _rel) = FlexibleTestDriver::new(
                vec![Ok("sess-det-child".to_string())],
                Vec::new(),
                Vec::new(),
                &[],
            );
            let (engine, _pool) =
                spatiotemporal_03_4_make_engine(tmp.path(), MoltenConfig::default(), driver);
            let msg = json!({"role": "user", "content": "same-det-msg"});
            let ch = chain_of(&fingerprints(std::slice::from_ref(&msg)))
                .last()
                .cloned()
                .unwrap_or_default();
            engine.book.put(make_branch_for_test(
                "sess-det-parent",
                "acp",
                1,
                1,
                ch,
                100,
            ));
            engine
                .book
                .bind_client_scope_to_session("scope-det", "sess-det-parent")
                .expect("bind scope-det");
            let (parked, _prx) = ParkedMcpCall::new(
                Some("req-det-sub".to_string()),
                "mcp__local__Agent".to_string(),
                json!({"prompt": "work"}),
            );
            let parent_turn = make_synthetic_active_turn(
                "sess-det-parent",
                "scope-det",
                false,
                false,
                Some(SuspendedState {
                    calls: vec![parked],
                    payload: Vec::new(),
                    usage: json!({}),
                    request_turn_items: 2,
                    request_chain: "other-chain".to_string(),
                    round: 1,
                }),
            );
            engine
                .active_turns
                .lock()
                .unwrap()
                .insert("sess-det-parent".to_string(), parent_turn);

            let mut hdr = BTreeMap::new();
            hdr.insert(
                MOLTEN_CLIENT_SCOPE_HEADER.to_string(),
                "scope-det".to_string(),
            );
            let (st, body, resp_hdr) = wo_03_2_send_chat_with_body(
                &engine,
                hdr,
                json!({"model": "mock-model", "stream": false, "messages": [msg]}),
                ClientAbort::new(),
                "rid-det-mask",
            )
            .await;
            assert_eq!(st, StatusCode::OK, "body={body}");
            assert_eq!(
                test_header(&resp_hdr, MOLTEN_SESSION_HEADER),
                Some("sess-det-child")
            );
            assert_eq!(
                engine.parent_session_for_subagent("sess-det-child"),
                Some("sess-det-parent".to_string())
            );
        }

        // Subcases B, C, D (EB-05): explicit graft monotonically beats longer exact branch and
        // goes through check_graft_busy; subagent backend switch keeps graft scope unchanged.
        {
            let tmp = TempDir::new().expect("tempdir");
            let (d1, _rx1, _rel1) =
                FlexibleTestDriver::new(Vec::new(), Vec::new(), Vec::new(), &[]);
            let (d2, mut rx2, mut rel2) = FlexibleTestDriver::new(
                vec![
                    Ok("sess-graft-short-v2".to_string()),
                    Ok("sess-sub-graft-new".to_string()),
                ],
                Vec::new(),
                Vec::new(),
                &[2],
            );
            let (engine, _pool, _) = make_wo_03_4_two_slot_engine(
                tmp.path(),
                MoltenConfig::default(),
                d1,
                d2,
                Vec::new(),
            );

            // Subcase B (EB-05): graft wins monotonically over longer exact branch (busy -> 409, idle -> graft).
            let p_u1 = json!({"role": "user", "content": "prec-u1"});
            let p_a1 = json!({"role": "assistant", "content": "prec-a1"});
            let p_u2 = json!({"role": "user", "content": "prec-u2"});
            let p_u3 = json!({"role": "user", "content": "prec-u3"});
            let exact_long_chain =
                chain_of(&fingerprints(&[p_u1.clone(), p_a1.clone(), p_u2.clone()]))
                    .last()
                    .cloned()
                    .unwrap_or_default();
            engine.book.put(make_branch_for_test(
                "sess-graft-short",
                "slot1",
                2,
                2,
                "graft-short-c".to_string(),
                100,
            ));
            engine.book.put(make_branch_for_test(
                "sess-exact-long",
                "slot1",
                4,
                3,
                exact_long_chain,
                200,
            ));
            engine
                .book
                .bind_client_scope_to_session("scope-prec-a", "sess-graft-short")
                .expect("bind scope-prec-a");
            let mut hdr_b = BTreeMap::new();
            hdr_b.insert(
                MOLTEN_CLIENT_SCOPE_HEADER.to_string(),
                "scope-prec-a".to_string(),
            );
            engine
                .busy_sessions
                .lock()
                .unwrap()
                .insert("sess-graft-short".to_string());
            let (sb_busy, bb_busy, _) = wo_03_2_send_chat_with_body(
                &engine,
                hdr_b.clone(),
                json!({
                    "model": "slot2/mock-model",
                    "stream": false,
                    "messages": [p_u1.clone(), p_a1.clone(), p_u2.clone(), p_u3.clone()]
                }),
                ClientAbort::new(),
                "rid-prec-long-busy",
            )
            .await;
            assert_eq!(sb_busy, StatusCode::CONFLICT, "bb_busy={bb_busy}");
            assert_eq!(bb_busy["error"]["code"], json!("session_busy"));
            engine
                .busy_sessions
                .lock()
                .unwrap()
                .remove("sess-graft-short");

            let (sb, bb, hb) = wo_03_2_send_chat_with_body(
                &engine,
                hdr_b,
                json!({
                    "model": "slot2/mock-model",
                    "stream": false,
                    "messages": [p_u1, p_a1, p_u2, p_u3]
                }),
                ClientAbort::new(),
                "rid-prec-long",
            )
            .await;
            assert_eq!(sb, StatusCode::OK, "bb={bb}");
            assert_eq!(
                test_header(&hb, MOLTEN_SESSION_HEADER),
                Some("sess-graft-short-v2")
            );
            assert_eq!(
                engine
                    .book
                    .grafted_session_for_scope("scope-prec-a")
                    .map(|b| b.session_id),
                Some("sess-graft-short-v2".to_string())
            );
            assert!(
                engine
                    .book
                    .resolve_session_selector("sess-exact-long")
                    .is_ok(),
                "longer exact branch must remain untouched"
            );
            assert_eq!(recv_timed(&mut rx2, "prec-long prompt").await, Some(1));

            // Subcase C: found.items <= graft.items -> falls into check_graft_busy(graft, g_scope).
            let s_u1 = json!({"role": "user", "content": "short-u1"});
            let s_a1 = json!({"role": "assistant", "content": "short-a1"});
            let s_u3 = json!({"role": "user", "content": "short-u3"});
            let exact_short_chain = chain_of(&fingerprints(&[s_u1.clone(), s_a1.clone()]))
                .last()
                .cloned()
                .unwrap_or_default();
            engine.book.put(make_branch_for_test(
                "sess-graft-long",
                "slot1",
                5,
                5,
                "graft-long-c".to_string(),
                100,
            ));
            engine.book.put(make_branch_for_test(
                "sess-exact-short",
                "slot1",
                2,
                2,
                exact_short_chain,
                200,
            ));
            engine
                .book
                .bind_client_scope_to_session("scope-prec-b", "sess-graft-long")
                .expect("bind scope-prec-b");
            engine
                .busy_sessions
                .lock()
                .unwrap()
                .insert("sess-graft-long".to_string());
            let mut hdr_c = BTreeMap::new();
            hdr_c.insert(
                MOLTEN_CLIENT_SCOPE_HEADER.to_string(),
                "scope-prec-b".to_string(),
            );
            let (sc, bc, _) = wo_03_2_send_chat_with_body(
                &engine,
                hdr_c,
                json!({
                    "model": "slot1/mock-model",
                    "stream": false,
                    "messages": [s_u1, s_a1, s_u3]
                }),
                ClientAbort::new(),
                "rid-prec-short",
            )
            .await;
            assert_eq!(sc, StatusCode::CONFLICT, "bc={bc}");
            assert_eq!(bc["error"]["code"], json!("session_busy"));

            // Subcase D: subagent session switching backends does not rebind matched_graft_scope.
            engine.book.put(make_branch_for_test(
                "sess-sub-graft-old",
                "slot1",
                1,
                1,
                "sub-g-c".to_string(),
                100,
            ));
            engine.book.put(make_branch_for_test(
                "sess-sub-graft-keep",
                "slot1",
                1,
                1,
                "sub-g-keep".to_string(),
                50,
            ));
            engine
                .book
                .bind_client_scope_to_session("scope-sub-g", "sess-sub-graft-old")
                .expect("bind scope-sub-g");
            engine.record_subagent_parent("sess-sub-graft-old", "sess-sub-g-parent");
            let mut hdr_d = BTreeMap::new();
            hdr_d.insert(
                MOLTEN_CLIENT_SCOPE_HEADER.to_string(),
                "scope-sub-g".to_string(),
            );
            let eng_d = engine.clone();
            let run_d = tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &eng_d,
                    hdr_d,
                    json!({
                        "model": "slot2/mock-model",
                        "stream": false,
                        "messages": [{"role": "user", "content": "sub-g-cont"}]
                    }),
                    ClientAbort::new(),
                    "rid-sub-graft-sw",
                )
                .await
            });
            assert_eq!(recv_timed(&mut rx2, "sub-graft prompt").await, Some(2));
            // migrate_session_events moves scope-sub-g to sess-sub-graft-new during setup and
            // completion drops superseded sess-sub-graft-old; rebind to a live branch while prompt
            // is in flight so completion exercises the subagent_parent guard.
            engine
                .book
                .bind_client_scope_to_session("scope-sub-g", "sess-sub-graft-keep")
                .expect("rebind scope-sub-g during prompt");
            rel2.remove(&2).unwrap().send(()).unwrap();
            let (sd, bd, hd) = await_timed(run_d, "sub-graft finish")
                .await
                .expect("sub-graft join");
            assert_eq!(sd, StatusCode::OK, "bd={bd}");
            assert_eq!(
                test_header(&hd, MOLTEN_SESSION_HEADER),
                Some("sess-sub-graft-new")
            );
            assert_eq!(
                engine
                    .book
                    .grafted_session_for_scope("scope-sub-g")
                    .map(|b| b.session_id),
                Some("sess-sub-graft-keep".to_string())
            );
        }
    }

    #[tokio::test]
    async fn wo_03_4_error_logs_404_409_plane_rejected_and_supersede_branches() {
        let tmp = TempDir::new().expect("tempdir");
        let driver = CancelHookDriver::new(
            vec![Ok("sess-sup-err-fresh".to_string())],
            vec![Ok("sess-sup-ok".to_string())],
        );
        let (engine, _pool) =
            spatiotemporal_03_4_make_engine(tmp.path(), MoltenConfig::default(), driver.clone());
        let engine_w = Arc::downgrade(&engine);
        *driver.on_cancel.lock().unwrap() = Some(Box::new(move |sid: &str| {
            if sid == "sess-sup-err" {
                if let Some(eng) = engine_w.upgrade() {
                    eng.busy_sessions.lock().unwrap().insert(sid.to_string());
                }
            }
        }));

        // 404 unknown session log and exact error message.
        let mut h404 = BTreeMap::new();
        h404.insert(
            MOLTEN_SESSION_HEADER.to_string(),
            "sess-missing-404".to_string(),
        );
        let (s404, b404, _) = wo_03_2_send_chat_with_body(
            &engine,
            h404,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "missing"}]
            }),
            ClientAbort::new(),
            "rid-log-404",
        )
        .await;
        assert_eq!(s404, StatusCode::NOT_FOUND, "b404={b404}");
        assert_eq!(
            b404["error"]["message"].as_str(),
            Some("unknown session id: sess-missing-404")
        );

        // 409 busy session log.
        engine.book.put(make_branch_for_test(
            "sess-busy-409",
            "acp",
            1,
            1,
            "c-busy".to_string(),
            100,
        ));
        engine
            .busy_sessions
            .lock()
            .unwrap()
            .insert("sess-busy-409".to_string());
        let mut h409 = BTreeMap::new();
        h409.insert(
            MOLTEN_SESSION_HEADER.to_string(),
            "sess-busy-409".to_string(),
        );
        let (s409, b409, _) = wo_03_2_send_chat_with_body(
            &engine,
            h409,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "busy"}]
            }),
            ClientAbort::new(),
            "rid-log-409",
        )
        .await;
        assert_eq!(s409, StatusCode::CONFLICT, "b409={b409}");

        // resolve_turn_plane rejection log records exact rid.
        engine.book.put(make_branch_for_test(
            "sess-bad-plane",
            "acp",
            1,
            1,
            "c-bad-plane".to_string(),
            100,
        ));
        engine
            .book
            .set_plane_binding("sess-bad-plane", None, &[plane_spec("../bad")])
            .expect("bind invalid plane");
        let mut h_bad = BTreeMap::new();
        h_bad.insert(
            MOLTEN_SESSION_HEADER.to_string(),
            "sess-bad-plane".to_string(),
        );
        let (s_bad, b_bad, _) = wo_03_2_send_chat_with_body(
            &engine,
            h_bad,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "bad plane"}]
            }),
            ClientAbort::new(),
            "rid-plane-rej-log",
        )
        .await;
        assert_eq!(s_bad, StatusCode::BAD_REQUEST, "b_bad={b_bad}");

        let raw_log = std::fs::read_to_string(engine.logger.log_path()).expect("read request log");
        let entries: Vec<Value> = raw_log
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str::<Value>(l).expect("parse log line"))
            .collect();
        let rec_404 = entries
            .iter()
            .find(|v| v["rid"] == json!("rid-log-404"))
            .expect("404 log entry");
        assert_eq!(rec_404["status"], json!(404));
        assert_eq!(rec_404["err"], json!("unknown_session"));
        let rec_409 = entries
            .iter()
            .find(|v| v["rid"] == json!("rid-log-409"))
            .expect("409 log entry");
        assert_eq!(rec_409["status"], json!(409));
        assert_eq!(rec_409["err"], json!("session_busy"));
        let rec_plane = entries
            .iter()
            .find(|v| {
                v["err"]
                    .as_str()
                    .is_some_and(|e| e.starts_with("plane_rejected:"))
            })
            .expect("plane_rejected log entry");
        assert_eq!(rec_plane["rid"], json!("rid-plane-rej-log"));

        // SuspendAction::Supersede with resolve_branch returning Ok.
        engine.book.put(make_branch_for_test(
            "sess-sup-ok",
            "acp",
            1,
            1,
            "c-sup-ok".to_string(),
            100,
        ));
        let (p_ok, _rx_ok) = ParkedMcpCall::new(
            Some("req-sup-ok".to_string()),
            "AskUserQuestion".to_string(),
            json!({"question": "ok?"}),
        );
        let sup_ok_turn = make_synthetic_active_turn(
            "sess-sup-ok",
            "sc-sup-ok",
            false,
            false,
            Some(SuspendedState {
                calls: vec![p_ok],
                payload: Vec::new(),
                usage: json!({}),
                request_turn_items: 2,
                request_chain: "other-ok".to_string(),
                round: 1,
            }),
        );
        engine
            .active_turns
            .lock()
            .unwrap()
            .insert("sess-sup-ok".to_string(), sup_ok_turn.clone());
        let mut h_sup_ok = BTreeMap::new();
        h_sup_ok.insert(MOLTEN_SESSION_HEADER.to_string(), "sess-sup-ok".to_string());
        let (s_ok, b_ok, rh_ok) = wo_03_2_send_chat_with_body(
            &engine,
            h_sup_ok,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "brand-new-sup-ok"}]
            }),
            ClientAbort::new(),
            "rid-sup-ok",
        )
        .await;
        assert_eq!(s_ok, StatusCode::OK, "b_ok={b_ok}");
        assert_eq!(
            test_header(&rh_ok, MOLTEN_SESSION_HEADER),
            Some("sess-sup-ok")
        );
        assert!(sup_ok_turn.inner.lock().unwrap().superseded);

        // SuspendAction::Supersede with resolve_branch returning Err after cancel marks busy.
        engine.book.put(make_branch_for_test(
            "sess-sup-err",
            "acp",
            1,
            1,
            "c-sup-err".to_string(),
            100,
        ));
        let (p_err, _rx_err) = ParkedMcpCall::new(
            Some("req-sup-err".to_string()),
            "AskUserQuestion".to_string(),
            json!({"question": "err?"}),
        );
        let sup_err_turn = make_synthetic_active_turn(
            "sess-sup-err",
            "sc-sup-err",
            false,
            false,
            Some(SuspendedState {
                calls: vec![p_err],
                payload: Vec::new(),
                usage: json!({}),
                request_turn_items: 2,
                request_chain: "other-err".to_string(),
                round: 1,
            }),
        );
        engine
            .active_turns
            .lock()
            .unwrap()
            .insert("sess-sup-err".to_string(), sup_err_turn.clone());
        let mut h_sup_err = BTreeMap::new();
        h_sup_err.insert(
            MOLTEN_SESSION_HEADER.to_string(),
            "sess-sup-err".to_string(),
        );
        let (s_err, b_err, rh_err) = wo_03_2_send_chat_with_body(
            &engine,
            h_sup_err,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "brand-new-sup-err"}]
            }),
            ClientAbort::new(),
            "rid-sup-err",
        )
        .await;
        assert_eq!(s_err, StatusCode::OK, "b_err={b_err}");
        assert_eq!(
            test_header(&rh_err, MOLTEN_SESSION_HEADER),
            Some("sess-sup-err-fresh")
        );
        assert!(sup_err_turn.inner.lock().unwrap().superseded);
    }

    #[tokio::test]
    async fn wo_03_4_migration_error_paths_vault_supersede_client_gone_same_sid_rebuild_and_dedup_empty_ledger()
     {
        // Subcase A1 (m1600): superseded backend-switch migrates vault handles to the new session.
        {
            let tmp = TempDir::new().expect("tempdir");
            let (d1, _rx1, _rel1) =
                FlexibleTestDriver::new(Vec::new(), Vec::new(), Vec::new(), &[]);
            let (d2, _rx2, _rel2) = FlexibleTestDriver::new(
                vec![Ok("sess-sup-vault-new".to_string())],
                Vec::new(),
                Vec::new(),
                &[],
            );
            let (engine, _pool, _) = make_wo_03_4_two_slot_engine(
                tmp.path(),
                MoltenConfig::default(),
                d1,
                d2,
                Vec::new(),
            );
            let vault = Arc::new(SessionVaultStore::new());
            engine.set_vault_store(vault.clone());
            let secret = "sk-sup-vault-0123456789abcdef";
            let handle = vault.scrub_inbound_text("sess-sup-vault-old", "read_file", secret);
            let msg = json!({"role": "user", "content": "vault-sup-msg"});
            let ch = chain_of(&fingerprints(std::slice::from_ref(&msg)))
                .last()
                .cloned()
                .unwrap_or_default();
            engine.book.put(make_branch_for_test(
                "sess-sup-vault-old",
                "slot1",
                1,
                1,
                ch,
                100,
            ));
            let (st, body, hdr) = wo_03_2_send_chat_with_body(
                &engine,
                BTreeMap::new(),
                json!({"model": "slot2/mock-model", "stream": false, "messages": [msg]}),
                ClientAbort::new(),
                "rid-sup-vault",
            )
            .await;
            assert_eq!(st, StatusCode::OK, "body={body}");
            assert_eq!(
                test_header(&hdr, MOLTEN_SESSION_HEADER),
                Some("sess-sup-vault-new")
            );
            let mut payload = json!({"content": handle});
            assert_eq!(
                vault.rehydrate_outbound_json("sess-sup-vault-new", &mut payload),
                1
            );
            assert_eq!(payload["content"], json!(secret));
        }

        // Subcase A2 (m1599): superseded backend-switch event migration failure returns 500.
        {
            let tmp = TempDir::new().expect("tempdir");
            let db_path = state_db_path(tmp.path());
            let (d1, _rx1, _rel1) =
                FlexibleTestDriver::new(Vec::new(), Vec::new(), Vec::new(), &[]);
            let (d2, _rx2, _rel2) = FlexibleTestDriver::new(
                vec![Ok("sess-sup-err-new".to_string())],
                Vec::new(),
                Vec::new(),
                &[],
            );
            let (engine, _pool, _) = make_wo_03_4_two_slot_engine(
                tmp.path(),
                MoltenConfig::default(),
                d1,
                d2,
                Vec::new(),
            );
            let msg = json!({"role": "user", "content": "sup-err-msg"});
            let ch = chain_of(&fingerprints(std::slice::from_ref(&msg)))
                .last()
                .cloned()
                .unwrap_or_default();
            engine.book.put(make_branch_for_test(
                "sess-sup-err-old",
                "slot1",
                1,
                1,
                ch,
                100,
            ));
            let _ = engine.book.append_session_event(
                "sess-sup-err-old",
                SessionEventKind::UserTurn,
                None,
                None,
                None,
                None,
                "seed-event".to_string(),
                None,
            );
            run_sqlite3_stmt(
                &db_path,
                "CREATE TRIGGER abort_mig BEFORE INSERT ON session_events BEGIN SELECT RAISE(ABORT, 'mig_fail'); END;",
            );
            let (st, body, _) = wo_03_2_send_chat_with_body(
                &engine,
                BTreeMap::new(),
                json!({"model": "slot2/mock-model", "stream": false, "messages": [msg]}),
                ClientAbort::new(),
                "rid-sup-mig-err",
            )
            .await;
            assert_eq!(st, StatusCode::INTERNAL_SERVER_ERROR, "body={body}");
            assert!(
                body["error"]["message"]
                    .as_str()
                    .unwrap_or("")
                    .contains("failed to migrate session events"),
                "body={body}"
            );
        }

        // Subcase B (m1602): cold-resume-load event migration failure returns 500.
        {
            let tmp = TempDir::new().expect("tempdir");
            let db_path = state_db_path(tmp.path());
            let (driver, _rx, _rel) = FlexibleTestDriver::new(
                vec![Ok("sess-cr-mig-old".to_string())],
                vec![Ok("sess-cr-mig-new".to_string())],
                Vec::new(),
                &[],
            );
            let (engine, mcp_pool) =
                spatiotemporal_03_4_make_engine(tmp.path(), MoltenConfig::default(), driver);
            let m1 = json!({"role": "user", "content": "cr-mig-seed"});
            let (s1, b1, _) = wo_03_2_send_chat_with_body(
                &engine,
                BTreeMap::new(),
                json!({"model": "mock-model", "stream": false, "messages": [m1.clone()]}),
                ClientAbort::new(),
                "rid-cr-mig-1",
            )
            .await;
            assert_eq!(s1, StatusCode::OK, "b1={b1}");
            mcp_pool.release_live_session("sess-cr-mig-old", "test_cold");
            run_sqlite3_stmt(
                &db_path,
                "CREATE TRIGGER abort_mig BEFORE INSERT ON session_events BEGIN SELECT RAISE(ABORT, 'mig_fail'); END;",
            );
            let (s2, b2, _) = wo_03_2_send_chat_with_body(
                &engine,
                BTreeMap::new(),
                json!({
                    "model": "mock-model",
                    "stream": false,
                    "messages": [
                        m1,
                        {"role": "assistant", "content": "reply-1"},
                        {"role": "user", "content": "cr-mig-cont"}
                    ]
                }),
                ClientAbort::new(),
                "rid-cr-mig-2",
            )
            .await;
            assert_eq!(s2, StatusCode::INTERNAL_SERVER_ERROR, "b2={b2}");
            assert!(
                b2["error"]["message"]
                    .as_str()
                    .unwrap_or("")
                    .contains("failed to migrate session events"),
                "b2={b2}"
            );
        }

        // Subcase C (m1604): cold-resume-load ClientGone returns error without rebuilding.
        {
            let tmp = TempDir::new().expect("tempdir");
            let (driver, _rx, _rel) = FlexibleTestDriver::new(
                vec![Ok("sess-cr-gone".to_string())],
                vec![Err(DriverError::ClientGone)],
                Vec::new(),
                &[],
            );
            let (engine, mcp_pool) = spatiotemporal_03_4_make_engine(
                tmp.path(),
                MoltenConfig::default(),
                driver.clone(),
            );
            let m1 = json!({"role": "user", "content": "cr-gone-seed"});
            let (s1, b1, _) = wo_03_2_send_chat_with_body(
                &engine,
                BTreeMap::new(),
                json!({"model": "mock-model", "stream": false, "messages": [m1.clone()]}),
                ClientAbort::new(),
                "rid-cr-gone-1",
            )
            .await;
            assert_eq!(s1, StatusCode::OK, "b1={b1}");
            mcp_pool.release_live_session("sess-cr-gone", "test_cold");
            // DriverError::ClientGone records 499 without finishing the non-streaming TurnSink
            // (sink_for_headers stays alive across rx.await), so wait on the log entry and abort.
            let req2_engine = engine.clone();
            let req2 = tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &req2_engine,
                    BTreeMap::new(),
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [
                            m1,
                            {"role": "assistant", "content": "reply-1"},
                            {"role": "user", "content": "cr-gone-cont"}
                        ]
                    }),
                    ClientAbort::new(),
                    "rid-cr-gone-2",
                )
                .await
            });
            wo_03_2_wait_until(
                || {
                    std::fs::read_to_string(engine.logger.log_path())
                        .ok()
                        .is_some_and(|raw| {
                            raw.lines().any(|l| {
                                serde_json::from_str::<Value>(l).ok().is_some_and(|v| {
                                    v["rid"] == json!("rid-cr-gone-2")
                                        && v["status"] == json!(499)
                                        && v["err"] == json!("client_gone")
                                })
                            })
                        })
                },
                "cold-resume ClientGone 499 log",
            )
            .await;
            req2.abort();
            let _ = req2.await;
            assert!(!mcp_pool.is_session_live("sess-cr-gone"));
            assert_eq!(driver.load_calls.lock().unwrap().len(), 1);
            assert_eq!(driver.new_seq.load(Ordering::Relaxed), 0);
            assert_eq!(driver.prompt_calls.load(Ordering::SeqCst), 1);
        }

        // Subcase D (m1611): cold-resume rebuild returning the same session ID keeps it cleanly.
        {
            let tmp = TempDir::new().expect("tempdir");
            let (driver, _rx, _rel) = FlexibleTestDriver::new(
                vec![
                    Ok("sess-cr-same".to_string()),
                    Ok("sess-cr-same".to_string()),
                ],
                vec![Err(DriverError::Rpc("session gone".to_string()))],
                Vec::new(),
                &[],
            );
            let (engine, mcp_pool) =
                spatiotemporal_03_4_make_engine(tmp.path(), MoltenConfig::default(), driver);
            let m1 = json!({"role": "user", "content": "cr-same-seed"});
            let (s1, b1, _) = wo_03_2_send_chat_with_body(
                &engine,
                BTreeMap::new(),
                json!({"model": "mock-model", "stream": false, "messages": [m1.clone()]}),
                ClientAbort::new(),
                "rid-cr-same-1",
            )
            .await;
            assert_eq!(s1, StatusCode::OK, "b1={b1}");
            mcp_pool.release_live_session("sess-cr-same", "test_cold");
            let (s2, b2, h2) = wo_03_2_send_chat_with_body(
                &engine,
                BTreeMap::new(),
                json!({
                    "model": "mock-model",
                    "stream": false,
                    "messages": [
                        m1,
                        {"role": "assistant", "content": "reply-1"},
                        {"role": "user", "content": "cr-same-cont"}
                    ]
                }),
                ClientAbort::new(),
                "rid-cr-same-2",
            )
            .await;
            assert_eq!(s2, StatusCode::OK, "b2={b2}");
            assert_eq!(
                test_header(&h2, MOLTEN_SESSION_HEADER),
                Some("sess-cr-same")
            );
        }

        // Subcase E (m1621): same_point retry with empty ledger (latest_seq == 0) still records UserTurn.
        {
            let tmp = TempDir::new().expect("tempdir");
            let (d1, _rx1, _rel1) = FlexibleTestDriver::new(
                vec![Ok("sess-empty-ledger-new".to_string())],
                Vec::new(),
                Vec::new(),
                &[],
            );
            let (d2, _rx2, _rel2) =
                FlexibleTestDriver::new(Vec::new(), Vec::new(), Vec::new(), &[]);
            let (engine, _pool, _) = make_wo_03_4_two_slot_engine(
                tmp.path(),
                MoltenConfig::default(),
                d1,
                d2,
                Vec::new(),
            );
            let msg = json!({"role": "user", "content": "empty-ledger-msg"});
            let ch = chain_of(&fingerprints(std::slice::from_ref(&msg)))
                .last()
                .cloned()
                .unwrap_or_default();
            engine.book.put(make_branch_for_test(
                "sess-empty-ledger-old",
                "slot1",
                1,
                1,
                ch,
                100,
            ));
            let (st, body, _) = wo_03_2_send_chat_with_body(
                &engine,
                BTreeMap::new(),
                json!({"model": "slot1/mock-model", "stream": false, "messages": [msg]}),
                ClientAbort::new(),
                "rid-empty-ledger",
            )
            .await;
            assert_eq!(st, StatusCode::OK, "body={body}");
            let batch = engine
                .book
                .sync_session_events("sess-empty-ledger-new", 0, 10)
                .expect("sync empty ledger");
            assert_eq!(
                batch
                    .events
                    .iter()
                    .filter(
                        |e| e.kind == SessionEventKind::UserTurn && e.summary == "empty-ledger-msg"
                    )
                    .count(),
                1
            );
        }

        // Subcase F (m1629): session-rebuild adopt_switched_session migration failure returns 500.
        {
            let tmp = TempDir::new().expect("tempdir");
            let db_path = state_db_path(tmp.path());
            let (driver, mut started_rx, mut releases) = FlexibleTestDriver::new(
                vec![
                    Ok("sess-rb-mig-old".to_string()),
                    Ok("sess-rb-mig-new".to_string()),
                ],
                Vec::new(),
                vec![Err(DriverError::Rpc(
                    "Error: Session ID 11111111-1111-1111-1111-111111111111 is already in use."
                        .to_string(),
                ))],
                &[1],
            );
            let (engine, _pool) =
                spatiotemporal_03_4_make_engine(tmp.path(), MoltenConfig::default(), driver);
            let eng_bg = engine.clone();
            let run = tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &eng_bg,
                    BTreeMap::new(),
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [{"role": "user", "content": "rb-mig-msg"}]
                    }),
                    ClientAbort::new(),
                    "rid-rb-mig",
                )
                .await
            });
            assert_eq!(recv_timed(&mut started_rx, "rb-mig start").await, Some(1));
            run_sqlite3_stmt(
                &db_path,
                "CREATE TRIGGER abort_mig BEFORE INSERT ON session_events BEGIN SELECT RAISE(ABORT, 'mig_fail'); END;",
            );
            releases.remove(&1).unwrap().send(()).unwrap();
            let (st, body, _) = await_timed(run, "rb-mig finish")
                .await
                .expect("rb-mig join");
            assert_eq!(st, StatusCode::INTERNAL_SERVER_ERROR, "body={body}");
            assert!(
                body["error"]["message"]
                    .as_str()
                    .unwrap_or("")
                    .contains("failed to migrate session events"),
                "body={body}"
            );
            run_sqlite3_stmt(&db_path, "DROP TRIGGER abort_mig;");
            assert!(
                !engine
                    .book
                    .all()
                    .iter()
                    .any(|b| b.session_id == "sess-rb-mig-new")
            );
        }

        // Subcase G (m1616): session_registered stays true across session-rebuild retry.
        {
            let tmp = TempDir::new().expect("tempdir");
            let (driver, mut started_rx, mut releases) = FlexibleTestDriver::new(
                vec![Ok("sess-reg-1".to_string()), Ok("sess-reg-2".to_string())],
                Vec::new(),
                vec![
                    Err(DriverError::Rpc(
                        "Error: Session ID 22222222-2222-2222-2222-222222222222 is already in use."
                            .to_string(),
                    )),
                    Ok(PromptOutcome {
                        response: "ok-after-rebuild".to_string(),
                        stop_reason: Some("end_turn".to_string()),
                        usage: None,
                        image_direct_supported: None,
                    }),
                ],
                &[1],
            );
            let (engine, _pool) =
                spatiotemporal_03_4_make_engine(tmp.path(), MoltenConfig::default(), driver);
            let (parked, _prx) = ParkedMcpCall::new(
                Some("req-reg-parent".to_string()),
                "mcp__local__Agent".to_string(),
                json!({"prompt": "work"}),
            );
            let parent_turn = make_synthetic_active_turn(
                "sess-reg-parent",
                "sc-reg-parent",
                false,
                false,
                Some(SuspendedState {
                    calls: vec![parked],
                    payload: Vec::new(),
                    usage: json!({}),
                    request_turn_items: 1,
                    request_chain: "c-reg-parent".to_string(),
                    round: 1,
                }),
            );
            engine
                .active_turns
                .lock()
                .unwrap()
                .insert("sess-reg-parent".to_string(), parent_turn);
            let eng_bg = engine.clone();
            let run = tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &eng_bg,
                    BTreeMap::new(),
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [{"role": "user", "content": "child-reg-prompt"}]
                    }),
                    ClientAbort::new(),
                    "rid-reg-once",
                )
                .await
            });
            assert_eq!(recv_timed(&mut started_rx, "reg-once start").await, Some(1));
            assert_eq!(
                engine.parent_session_for_subagent("sess-reg-1"),
                Some("sess-reg-parent".to_string())
            );
            engine.subagent_parents.lock().unwrap().remove("sess-reg-1");
            releases.remove(&1).unwrap().send(()).unwrap();
            let (st, body, hdr) = await_timed(run, "reg-once finish")
                .await
                .expect("reg-once join");
            assert_eq!(st, StatusCode::OK, "body={body}");
            assert_eq!(test_header(&hdr, MOLTEN_SESSION_HEADER), Some("sess-reg-2"));
            assert_eq!(engine.parent_session_for_subagent("sess-reg-2"), None);
        }
    }

    #[test]
    fn rate_limit_model_label_normalizes_effort_and_prefix() {
        assert_eq!(rate_limit_model_label("gpt-6.3-astra"), "gpt-6.3-astra");
        assert_eq!(
            rate_limit_model_label("gemini-4-neon-xhigh"),
            "gemini-4-neon"
        );
        assert_eq!(
            rate_limit_model_label("codex/gpt-6.3-astra-high"),
            "gpt-6.3-astra"
        );
        assert_eq!(rate_limit_model_label("  gpt-6-luna  "), "gpt-6-luna");
    }

    struct Wo031RecordingDriver {
        new_ids: Mutex<VecDeque<String>>,
        models: Vec<ModelEntry>,
        prompt_outcome: Mutex<Option<Result<PromptOutcome, DriverError>>>,
        prompt_calls: AtomicUsize,
        prompt_texts: Mutex<Vec<String>>,
        cancel_calls: Mutex<Vec<String>>,
        set_model_gate: Option<(
            mpsc::UnboundedSender<String>,
            Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
        )>,
        prompt_gate: Option<(
            mpsc::UnboundedSender<String>,
            Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
        )>,
    }

    impl Wo031RecordingDriver {
        fn new(
            ids: &[&str],
            models: Vec<ModelEntry>,
            outcome: Result<PromptOutcome, DriverError>,
        ) -> Arc<Self> {
            Arc::new(Self {
                new_ids: Mutex::new(ids.iter().map(|s| (*s).to_string()).collect()),
                models,
                prompt_outcome: Mutex::new(Some(outcome)),
                prompt_calls: AtomicUsize::new(0),
                prompt_texts: Mutex::new(Vec::new()),
                cancel_calls: Mutex::new(Vec::new()),
                set_model_gate: None,
                prompt_gate: None,
            })
        }

        fn with_set_model_gate(
            id: &str,
            models: Vec<ModelEntry>,
        ) -> (
            Arc<Self>,
            mpsc::UnboundedReceiver<String>,
            tokio::sync::oneshot::Sender<()>,
        ) {
            let (stx, srx) = mpsc::unbounded_channel();
            let (rtx, rrx) = tokio::sync::oneshot::channel();
            let drv = Arc::new(Self {
                new_ids: Mutex::new(VecDeque::from([id.to_string()])),
                models,
                prompt_outcome: Mutex::new(Some(Ok(PromptOutcome {
                    response: "unexpected-prompt".to_string(),
                    stop_reason: Some("end_turn".to_string()),
                    usage: None,
                    image_direct_supported: None,
                }))),
                prompt_calls: AtomicUsize::new(0),
                prompt_texts: Mutex::new(Vec::new()),
                cancel_calls: Mutex::new(Vec::new()),
                set_model_gate: Some((stx, Mutex::new(Some(rrx)))),
                prompt_gate: None,
            });
            (drv, srx, rtx)
        }

        fn with_prompt_gate(
            id: &str,
            models: Vec<ModelEntry>,
        ) -> (
            Arc<Self>,
            mpsc::UnboundedReceiver<String>,
            tokio::sync::oneshot::Sender<()>,
        ) {
            let (stx, srx) = mpsc::unbounded_channel();
            let (rtx, rrx) = tokio::sync::oneshot::channel();
            let drv = Arc::new(Self {
                new_ids: Mutex::new(VecDeque::from([id.to_string()])),
                models,
                prompt_outcome: Mutex::new(Some(Ok(PromptOutcome {
                    response: "late-response".to_string(),
                    stop_reason: Some("end_turn".to_string()),
                    usage: None,
                    image_direct_supported: None,
                }))),
                prompt_calls: AtomicUsize::new(0),
                prompt_texts: Mutex::new(Vec::new()),
                cancel_calls: Mutex::new(Vec::new()),
                set_model_gate: None,
                prompt_gate: Some((stx, Mutex::new(Some(rrx)))),
            });
            (drv, srx, rtx)
        }
    }

    impl ReasoningDriver for Wo031RecordingDriver {
        fn kind(&self) -> UpstreamKind {
            UpstreamKind::Acp
        }

        fn display_name(&self) -> &'static str {
            "wo031"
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
            let models = self.models.clone();
            Box::pin(async move { Ok(models) })
        }

        fn new_session<'life0, 'async_trait>(
            &'life0 self,
            _opts: SessionOpenOptions,
        ) -> Pin<Box<dyn Future<Output = Result<OpenedSession, DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            let sid = self
                .new_ids
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| "sess-wo031-default".to_string());
            let models = self.models.clone();
            Box::pin(async move {
                Ok(OpenedSession {
                    session_id: sid,
                    models,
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
            let models = self.models.clone();
            Box::pin(async move {
                Ok(OpenedSession {
                    session_id: sid,
                    models,
                })
            })
        }

        fn set_model<'life0, 'life1, 'life2, 'async_trait>(
            &'life0 self,
            session_id: &'life1 str,
            _model: &'life2 str,
        ) -> Pin<Box<dyn Future<Output = Result<(), DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            'life2: 'async_trait,
            Self: 'async_trait,
        {
            let sid = session_id.to_string();
            let gate = self
                .set_model_gate
                .as_ref()
                .and_then(|(tx, rx_m)| rx_m.lock().unwrap().take().map(|rx| (tx.clone(), rx)));
            Box::pin(async move {
                if let Some((tx, rx)) = gate {
                    let _ = tx.send(sid);
                    let _ = rx.await;
                }
                Ok(())
            })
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
            self.prompt_calls.fetch_add(1, Ordering::SeqCst);
            let joined = blocks
                .iter()
                .map(|b| format!("{b:?}"))
                .collect::<Vec<_>>()
                .join("\n");
            self.prompt_texts.lock().unwrap().push(joined);
            let sid = session_id.to_string();
            let gate = self
                .prompt_gate
                .as_ref()
                .and_then(|(tx, rx_m)| rx_m.lock().unwrap().take().map(|rx| (tx.clone(), rx)));
            let outcome = self
                .prompt_outcome
                .lock()
                .unwrap()
                .clone()
                .unwrap_or_else(|| {
                    Ok(PromptOutcome {
                        response: "ok".to_string(),
                        stop_reason: Some("end_turn".to_string()),
                        usage: None,
                        image_direct_supported: None,
                    })
                });
            Box::pin(async move {
                if let Some((tx, rx)) = gate {
                    let _ = tx.send(sid);
                    let _ = rx.await;
                }
                outcome
            })
        }

        fn cancel(&self, session_id: &str) {
            self.cancel_calls
                .lock()
                .unwrap()
                .push(session_id.to_string());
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

    #[test]
    fn wo_03_1_default_vault_and_interceptor_chain_stay_synchronized() {
        let tmp = TempDir::new().expect("tempdir");
        let (driver, _) = ScriptedDriver::new(&[], 0, false);
        let cfg = MoltenConfig::default();
        assert!(cfg.features.vault_redaction);
        assert!(cfg.features.syscall_interceptors);
        let (engine, _pool) = spatiotemporal_03_4_make_engine(tmp.path(), cfg, driver);

        let vault1 = engine.vault_store().expect("default vault mounted");
        let chain1 = engine
            .interceptor_chain()
            .expect("default interceptor chain mounted");
        let secret1 = "sk-wo031-default-0123456789abcdef";
        let handle1 = vault1.scrub_inbound_text("sess-sync", "read_file", secret1);
        assert_ne!(handle1, secret1);
        let ctx = molten_mcp::interceptor::SyscallContext::new("sess-sync", "write_file");
        let mut args1 = json!({"content": handle1});
        assert!(matches!(
            chain1.on_tool_call(&ctx, &mut args1),
            molten_mcp::interceptor::InterceptDecision::Proceed
        ));
        assert_eq!(args1["content"], json!(secret1));

        let stale_secret = "sk-wo031-stale-0123456789abcdef0000";
        let stale_handle = vault1.scrub_inbound_text("sess-sync", "read_file", stale_secret);
        let vault2 = Arc::new(SessionVaultStore::new());
        let secret2 = "sk-wo031-replaced-0123456789abcdef";
        let handle2 = vault2.scrub_inbound_text("sess-sync", "read_file", secret2);
        assert_ne!(stale_handle, handle2);
        engine.set_vault_store(vault2.clone());
        let chain2 = engine
            .interceptor_chain()
            .expect("refreshed interceptor chain");
        let mut args2 = json!({"content": handle2});
        assert!(matches!(
            chain2.on_tool_call(&ctx, &mut args2),
            molten_mcp::interceptor::InterceptDecision::Proceed
        ));
        assert_eq!(args2["content"], json!(secret2));
        let mut stale_args = json!({"content": stale_handle});
        assert!(matches!(
            chain2.on_tool_call(&ctx, &mut stale_args),
            molten_mcp::interceptor::InterceptDecision::ShortCircuit { is_error: true, .. }
        ));

        let custom_chain = Arc::new(InterceptorChain::new());
        engine.set_interceptor_chain(custom_chain.clone());
        let got_custom = engine.interceptor_chain().expect("custom chain");
        assert!(Arc::ptr_eq(&got_custom, &custom_chain));
        assert!(got_custom.is_empty());
    }

    #[tokio::test]
    async fn wo_03_1_subagent_vault_scope_external_block_kept_reply_and_failover_replay_redaction()
    {
        let tmp = TempDir::new().expect("tempdir");
        let d1 = Wo031RecordingDriver::new(
            &["sess-fail-old"],
            spatiotemporal_03_4_models(),
            Err(DriverError::Timeout("upstream timeout".to_string())),
        );
        let d2 = Wo031RecordingDriver::new(
            &["sess-fail-new"],
            spatiotemporal_03_4_models(),
            Ok(PromptOutcome {
                response: "recovered".to_string(),
                stop_reason: Some("end_turn".to_string()),
                usage: None,
                image_direct_supported: None,
            }),
        );
        let (engine, _pool, _slot1) = make_wo_03_4_two_slot_engine(
            tmp.path(),
            MoltenConfig::default(),
            d1,
            d2.clone(),
            vec!["slot2".to_string()],
        );
        let vault = engine.vault_store().expect("vault enabled");
        engine.record_subagent_parent("child-sid", "parent-sid");
        assert_eq!(engine.effective_vault_session_id("child-sid"), "parent-sid");
        assert_eq!(
            engine.effective_vault_session_id("parent-sid"),
            "parent-sid"
        );

        let block_secret = "sk-wo031-block-0123456789abcdef1234";
        let kept_secret = "sk-wo031-kept-0123456789abcdef5678";
        let big_body = format!("prefix {} {}", block_secret, "x".repeat(40_000));
        let blk = molten_core::history::ExtractedBlock {
            block_id: "cb-wo031".to_string(),
            kind: "tool-result".to_string(),
            scope: Some("tool".to_string()),
            label: Some("big-output".to_string()),
            bytes: big_body.len(),
            raw: big_body,
        };
        let scope_sid = engine.effective_vault_session_id("child-sid");
        assert!(
            engine
                .context_store
                .persist_context_blocks_with_vault(
                    "child-sid",
                    &[blk],
                    "rid-blk",
                    Some(&*vault),
                    Some(&scope_sid),
                )
                .is_some()
        );
        let blk_path = molten_core::context_store::context_dir_for(tmp.path(), "child-sid")
            .expect("ctx dir")
            .join("cb-wo031.txt");
        let stored_block_text = std::fs::read_to_string(&blk_path).expect("stored block file");
        assert!(!stored_block_text.contains(block_secret));
        assert!(stored_block_text.contains("$MOLTEN_VAULT_"));
        let mut blk_payload = json!({"content": stored_block_text});
        assert_eq!(
            vault.rehydrate_outbound_json("parent-sid", &mut blk_payload),
            1
        );
        assert!(
            blk_payload["content"]
                .as_str()
                .unwrap_or("")
                .contains(block_secret)
        );

        assert!(engine.context_store.write_kept_reply_with_vault(
            "child-sid",
            &format!("partial {kept_secret}"),
            Some(&*vault),
            Some(&scope_sid),
        ));
        let stored_kept = engine
            .context_store
            .read_kept_reply("child-sid")
            .expect("stored kept reply");
        assert!(!stored_kept.contains(kept_secret));
        let mut kept_payload = json!({"content": stored_kept});
        assert_eq!(
            vault.rehydrate_outbound_json("parent-sid", &mut kept_payload),
            1
        );
        assert!(
            kept_payload["content"]
                .as_str()
                .unwrap_or("")
                .contains(kept_secret)
        );

        // Failover replay scrubs plaintext secrets before sending to the backup slot.
        let replay_secret = "sk-wo031-replay-0123456789abcdef4321";
        let prior_msgs = vec![
            json!({"role": "user", "content": format!("seed {replay_secret}")}),
            json!({"role": "assistant", "content": "ack"}),
        ];
        engine.book.record_transcript("sess-fail-old", &prior_msgs);
        let ch = chain_of(&fingerprints(&prior_msgs))
            .last()
            .cloned()
            .unwrap_or_default();
        engine.book.put(make_branch_for_test(
            "sess-fail-old",
            "slot1",
            2,
            2,
            ch,
            100,
        ));
        let (st, body, hdr) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [
                    prior_msgs[0].clone(),
                    prior_msgs[1].clone(),
                    {"role": "user", "content": format!("follow {replay_secret}")}
                ]
            }),
            ClientAbort::new(),
            "rid-wo031-failover-scrub",
        )
        .await;
        assert_eq!(st, StatusCode::OK, "body={body}");
        assert_eq!(
            test_header(&hdr, MOLTEN_SESSION_HEADER),
            Some("sess-fail-new")
        );
        let sent_to_backup = d2.prompt_texts.lock().unwrap().join("\n");
        assert!(
            !sent_to_backup.contains(replay_secret),
            "plaintext secret leaked to failover backup: {sent_to_backup}"
        );
        assert!(
            sent_to_backup.contains("$MOLTEN_VAULT_"),
            "sent={sent_to_backup}"
        );
    }

    #[tokio::test]
    async fn wo_03_1_multi_turn_activate_reclaims_existing_session() {
        let tmp = TempDir::new().expect("tempdir");
        let (driver, _rx, _rel) = FlexibleTestDriver::new(
            vec![Ok("sess-orphan-new".to_string())],
            vec![Ok("sess-multi-reclaim".to_string())],
            Vec::new(),
            &[],
        );
        let (engine, _pool) =
            spatiotemporal_03_4_make_engine(tmp.path(), MoltenConfig::default(), driver);
        engine.book.put(make_branch_for_test(
            "sess-multi-reclaim",
            "acp",
            3,
            3,
            "older-chain".to_string(),
            500,
        ));
        let multi_msgs = json!([
            {"role": "user", "content": "turn-1"},
            {"role": "assistant", "content": "reply-1"},
            {"role": "user", "content": "turn-2"}
        ]);

        // EB-06: implicit activate without target or history match must NOT reclaim unrelated older-chain.
        let mut implicit_hdr = BTreeMap::new();
        implicit_hdr.insert(MOLTEN_ACTIVATE_HEADER.to_string(), "true".to_string());
        let (st_imp, body_imp, resp_imp) = wo_03_2_send_chat_with_body(
            &engine,
            implicit_hdr,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": multi_msgs.clone()
            }),
            ClientAbort::new(),
            "rid-wo031-multi-activate-implicit",
        )
        .await;
        assert_eq!(st_imp, StatusCode::OK, "body={body_imp}");
        assert_eq!(
            test_header(&resp_imp, MOLTEN_SESSION_HEADER),
            Some("sess-orphan-new")
        );

        // Explicit x-molten-session-id reclaims the target session accurately.
        let mut explicit_hdr = BTreeMap::new();
        explicit_hdr.insert(MOLTEN_ACTIVATE_HEADER.to_string(), "true".to_string());
        explicit_hdr.insert(
            MOLTEN_SESSION_HEADER.to_string(),
            "sess-multi-reclaim".to_string(),
        );
        let (st, body, resp_hdr) = wo_03_2_send_chat_with_body(
            &engine,
            explicit_hdr,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": multi_msgs
            }),
            ClientAbort::new(),
            "rid-wo031-multi-activate",
        )
        .await;
        assert_eq!(st, StatusCode::OK, "body={body}");
        assert_eq!(
            test_header(&resp_hdr, MOLTEN_SESSION_HEADER),
            Some("sess-multi-reclaim")
        );
    }

    #[tokio::test]
    async fn wo_03_1_abort_during_open_stateful_session_and_ephemeral_prompt_cancels_upstream() {
        // Subcase A: abort triggered while open_stateful_session finishes set_model cancels and skips prompt.
        {
            let tmp = TempDir::new().expect("tempdir");
            let (drv, mut started_rx, release_tx) = Wo031RecordingDriver::with_set_model_gate(
                "sess-abort-open",
                spatiotemporal_03_4_models(),
            );
            let (engine, _pool) =
                spatiotemporal_03_4_make_engine(tmp.path(), MoltenConfig::default(), drv.clone());
            let abort = ClientAbort::new();
            let abort_req = abort.clone();
            let eng = engine.clone();
            let task = tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &eng,
                    BTreeMap::new(),
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [{"role": "user", "content": "abort-me-open"}]
                    }),
                    abort_req,
                    "rid-wo031-abort-open",
                )
                .await
            });
            assert_eq!(
                recv_timed(&mut started_rx, "set_model entered").await,
                Some("sess-abort-open".to_string())
            );
            abort.abort();
            let _ = release_tx.send(());
            let _ = await_timed(task, "abort-open finished").await;
            assert_eq!(drv.prompt_calls.load(Ordering::SeqCst), 0);
            assert!(
                drv.cancel_calls
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|s| s == "sess-abort-open")
            );
        }

        // Subcase B: abort triggered while handle_ephemeral waits on driver.prompt immediately cancels upstream.
        {
            let tmp = TempDir::new().expect("tempdir");
            let (drv, mut started_rx, release_tx) = Wo031RecordingDriver::with_prompt_gate(
                "sess-abort-eph",
                spatiotemporal_03_4_models(),
            );
            let (engine, _pool) =
                spatiotemporal_03_4_make_engine(tmp.path(), MoltenConfig::default(), drv.clone());
            let abort = ClientAbort::new();
            let abort_req = abort.clone();
            let eng = engine.clone();
            let task = tokio::spawn(async move {
                let mut hdr = BTreeMap::new();
                hdr.insert("x-deepseek-harness-compact".to_string(), "1".to_string());
                wo_03_2_send_chat_with_body(
                    &eng,
                    hdr,
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [{"role": "user", "content": "summarize this"}]
                    }),
                    abort_req,
                    "rid-wo031-abort-eph",
                )
                .await
            });
            assert_eq!(
                recv_timed(&mut started_rx, "ephemeral prompt entered").await,
                Some("sess-abort-eph".to_string())
            );
            abort.abort();
            let _ = await_timed(task, "abort-eph exited without waiting for upstream").await;
            assert!(
                drv.cancel_calls
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|s| s == "sess-abort-eph")
            );
            let log_text =
                std::fs::read_to_string(engine.logger.log_path()).expect("read request log");
            let entry: Value = log_text
                .lines()
                .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                .find(|v| v.get("rid").and_then(Value::as_str) == Some("rid-wo031-abort-eph"))
                .expect("ephemeral abort log entry");
            assert_eq!(entry.get("how").and_then(Value::as_str), Some("ephemeral"));
            assert_eq!(entry.get("why").and_then(Value::as_str), Some("compaction"));
            assert_eq!(entry.get("status").and_then(Value::as_i64), Some(499));
            drop(release_tx);
        }
    }

    #[tokio::test]
    async fn wo_03_1_model_routing_auto_date_gemini_guard_and_sticky_failover() {
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path();
        let dated_models = vec![
            ModelEntry {
                id: "claude-sonnet-4-5-high".to_string(),
                name: "Claude Sonnet 4.5".to_string(),
            },
            ModelEntry {
                id: "claude-sonnet-4-5-low".to_string(),
                name: "Claude Sonnet 4.5 Low".to_string(),
            },
        ];
        let d1 = Wo031RecordingDriver::new(
            &["sess-s1-a", "sess-s1-return"],
            dated_models.clone(),
            Ok(PromptOutcome {
                response: "from-slot1".to_string(),
                stop_reason: Some("end_turn".to_string()),
                usage: None,
                image_direct_supported: None,
            }),
        );
        let d2 = Wo031RecordingDriver::new(
            &["sess-s2-sticky"],
            dated_models.clone(),
            Ok(PromptOutcome {
                response: "from-slot2".to_string(),
                stop_reason: Some("end_turn".to_string()),
                usage: None,
                image_direct_supported: None,
            }),
        );
        let mut cfg = MoltenConfig::default();
        cfg.acp.mcp_ready_wait_ms = Some(0);
        cfg.acp.mcp_ready_retries = 0;
        cfg.min_interval_ms = 0;
        cfg.jitter_ms = 0;
        let logger = Arc::new(RequestLogger::new(dir));
        let book = Arc::new(BranchBook::new(dir));
        let task_ledger = Arc::new(TaskLedger::new(dir));
        let context_store = Arc::new(ContextStore::new(dir, None, None, None));
        let mcp_pool = McpPoolManager::new(
            McpPoolManagerConfig {
                dir: dir.to_path_buf(),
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
        let slot1 = BackendSlot::from_named_driver(
            "slot1",
            &cfg,
            dir,
            d1.clone(),
            true,
            vec!["slot2".to_string()],
            None,
            None,
        );
        slot1.set_models(dated_models.clone());
        let slot2 = BackendSlot::from_named_driver(
            "slot2",
            &cfg,
            dir,
            d2.clone(),
            false,
            Vec::new(),
            None,
            None,
        );
        slot2.set_models(dated_models);
        let gemini_client = GeminiApiClient::new(
            "http://127.0.0.1:9".to_string(),
            "test-key".to_string(),
            1000,
        );
        let engine = TurnEngine::new_with_slots(
            cfg,
            dir.to_path_buf(),
            vec![slot1.clone(), slot2.clone()],
            Some(gemini_client),
            book,
            task_ledger,
            context_store,
            Some(mcp_pool),
            Arc::new(TraceRecorder::from_acp_config(
                &MoltenConfig::default().acp,
                dir,
            )),
            logger,
        );

        assert_eq!(
            engine
                .resolve_backend_model("auto", None)
                .map(|(s, m)| (s.id.clone(), m.id)),
            Some(("slot1".to_string(), "claude-sonnet-4-5-high".to_string()))
        );
        assert_eq!(
            engine
                .resolve_backend_model("default", None)
                .map(|(s, m)| (s.id.clone(), m.id)),
            Some(("slot1".to_string(), "claude-sonnet-4-5-high".to_string()))
        );
        assert_eq!(
            engine
                .resolve_backend_model("", None)
                .map(|(s, m)| (s.id.clone(), m.id)),
            Some(("slot1".to_string(), "claude-sonnet-4-5-high".to_string()))
        );
        assert_eq!(
            engine
                .resolve_backend_model("claude-sonnet-4-5-20250929", None)
                .map(|(s, m)| (s.id.clone(), m.id)),
            Some(("slot1".to_string(), "claude-sonnet-4-5-high".to_string()))
        );
        assert!(engine.is_gemini_api_routable_model("gemini-2.5-pro"));
        assert!(engine.is_gemini_api_routable_model("gemini-api/custom-gem"));
        assert!(!engine.is_gemini_api_routable_model("auto"));
        assert!(!engine.is_gemini_api_routable_model("unknown-foo-model"));
        assert!(!engine.is_gemini_api_routable_model("claude-nonexistent-99"));

        for bad in ["unknown-foo-model", "claude-nonexistent-99"] {
            let (st, body, _) = wo_03_2_send_chat_with_body(
                &engine,
                BTreeMap::new(),
                json!({
                    "model": bad,
                    "stream": false,
                    "messages": [{"role": "user", "content": "hi"}]
                }),
                ClientAbort::new(),
                "rid-wo031-bad-model",
            )
            .await;
            assert_eq!(st, StatusCode::BAD_REQUEST, "model={bad}, body={body}");
        }

        // Sticky failover: slot1 cools down -> turn 1 lands on slot2 -> slot1 recovers -> turn 2 stays on slot2.
        slot1.cool_down(dir, 60_000, "timeout");
        let m1 = json!({"role": "user", "content": "sticky-1"});
        let (s1, b1, h1) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({
                "model": "claude-sonnet-4-5",
                "stream": false,
                "messages": [m1.clone()]
            }),
            ClientAbort::new(),
            "rid-wo031-sticky-1",
        )
        .await;
        assert_eq!(s1, StatusCode::OK, "b1={b1}");
        assert_eq!(
            test_header(&h1, MOLTEN_SESSION_HEADER),
            Some("sess-s2-sticky")
        );
        assert_eq!(test_header(&h1, MOLTEN_BACKEND_SLOT_HEADER), Some("slot2"));

        if let Ok(mut g) = slot1.cooldown.lock() {
            *g = (0, String::new());
        }
        assert!(slot1.is_cooling_down().is_none());
        let (s2, b2, h2) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({
                "model": "claude-sonnet-4-5",
                "stream": false,
                "messages": [
                    m1.clone(),
                    {"role": "assistant", "content": "from-slot2"},
                    {"role": "user", "content": "sticky-2"}
                ]
            }),
            ClientAbort::new(),
            "rid-wo031-sticky-2",
        )
        .await;
        assert_eq!(s2, StatusCode::OK, "b2={b2}");
        assert_eq!(
            test_header(&h2, MOLTEN_SESSION_HEADER),
            Some("sess-s2-sticky")
        );
        assert_eq!(test_header(&h2, MOLTEN_BACKEND_SLOT_HEADER), Some("slot2"));
        assert_eq!(d1.prompt_calls.load(Ordering::SeqCst), 0);

        // Explicit slot prefix overrides stickiness and switches back to slot1.
        let (s3, b3, h3) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({
                "model": "slot1/claude-sonnet-4-5",
                "stream": false,
                "messages": [
                    m1,
                    {"role": "assistant", "content": "from-slot2"},
                    {"role": "user", "content": "sticky-2"},
                    {"role": "assistant", "content": "from-slot2"},
                    {"role": "user", "content": "explicit-back"}
                ]
            }),
            ClientAbort::new(),
            "rid-wo031-sticky-3",
        )
        .await;
        assert_eq!(s3, StatusCode::OK, "b3={b3}");
        assert_eq!(test_header(&h3, MOLTEN_BACKEND_SLOT_HEADER), Some("slot1"));
        assert_eq!(d1.prompt_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn wo_03_1_terminal_commit_persists_branch_transcript_and_event_atomically() {
        let tmp = TempDir::new().expect("tempdir");
        let db_path = state_db_path(tmp.path());
        let (driver, _) = ScriptedDriver::new(&["sess-atomic-ok", "sess-atomic-fail"], 0, false);
        let (engine, _pool) =
            spatiotemporal_03_4_make_engine(tmp.path(), MoltenConfig::default(), driver);

        let (s1, b1, _) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "atomic-hello"}]
            }),
            ClientAbort::new(),
            "rid-wo031-atomic-1",
        )
        .await;
        assert_eq!(s1, StatusCode::OK, "b1={b1}");
        assert!(
            engine
                .book
                .all()
                .iter()
                .any(|b| b.session_id == "sess-atomic-ok")
        );
        assert!(!engine.book.session_transcript("sess-atomic-ok").is_empty());
        let evs = engine
            .book
            .sync_session_events("sess-atomic-ok", 0, 10)
            .expect("sync ok events");
        assert!(
            evs.events
                .iter()
                .any(|e| e.kind == SessionEventKind::UserTurn)
        );
        assert!(
            evs.events
                .iter()
                .any(|e| e.kind == SessionEventKind::AssistantTurn)
        );

        run_sqlite3_stmt(
            &db_path,
            "CREATE TRIGGER abort_assistant_ev BEFORE INSERT ON session_events WHEN NEW.kind = 'assistant_turn' BEGIN SELECT RAISE(ABORT, 'assistant_ev_fail'); END;",
        );
        let (s2, b2, _) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "atomic-rollback"}]
            }),
            ClientAbort::new(),
            "rid-wo031-atomic-2",
        )
        .await;
        assert_eq!(s2, StatusCode::OK, "b2={b2}");
        assert!(
            !engine
                .book
                .all()
                .iter()
                .any(|b| b.session_id == "sess-atomic-fail"),
            "branch must roll back with failed assistant_turn event"
        );
        assert!(
            engine
                .book
                .session_transcript("sess-atomic-fail")
                .is_empty(),
            "transcript must roll back with failed assistant_turn event"
        );
        run_sqlite3_stmt(&db_path, "DROP TRIGGER abort_assistant_ev;");
    }

    #[tokio::test]
    async fn wo_03_1_tool_resume_strips_trailing_tool_task_notices_ingests_and_routes_to_smallest_call()
     {
        let four_line_reminder = |xml: &str| {
            format!(
                "<system-reminder>\n[SYSTEM NOTIFICATION - NOT USER INPUT]\nThis is an automated background-task event, NOT a message from the user.\nDo NOT interpret this as user acknowledgement, confirmation, or response to any pending question.\nNo human input has been received; continue only if needed.\n{xml}\n</system-reminder>"
            )
        };
        let make_lines = |min_bytes: usize| {
            let mut body = String::new();
            let mut line = 1usize;
            while body.len() < min_bytes {
                body.push_str(&format!(
                    "{line}\tpub fn sample_{line}() {{ /* read payload */ }}\n"
                ));
                line += 1;
            }
            body.trim_end().to_string()
        };
        let hdr_for = |sid: &str| {
            let mut hdr = BTreeMap::new();
            hdr.insert(MOLTEN_SESSION_HEADER.to_string(), sid.to_string());
            hdr
        };

        // 1) 4 KiB Read + 4-line preamble 10 KiB <task-notification>.
        {
            let sid = "sess-wo031-tn-read";
            let (driver, mut started_rx, mut releases) = MultiGateDriver::new(&[sid], &[1]);
            let tmp = TempDir::new().expect("tempdir");
            let (engine, _pool) =
                spatiotemporal_03_4_make_engine(tmp.path(), MoltenConfig::default(), driver);

            let engine_bg = engine.clone();
            let first_run = tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine_bg,
                    BTreeMap::new(),
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [{"role": "user", "content": "start read with trailing notice"}]
                    }),
                    ClientAbort::new(),
                    "rid-wo031-tn-read-1",
                )
                .await
            });
            assert_eq!(
                recv_timed(&mut started_rx, "tn read started 1").await,
                Some(1)
            );
            let turn = spatiotemporal_03_4_wait_active_turn(&engine, sid).await;
            let (parked, parked_rx) = ParkedMcpCall::new(
                Some("req-wo031-tn-read".to_string()),
                "Read".to_string(),
                json!({"file_path": "/tmp/sample.rs"}),
            );
            let openai_id = parked.openai_id.clone();
            turn.inner.lock().unwrap().pending.push(parked);
            engine.suspend_turn(&turn);
            let (fs, fb, _) = tokio::time::timeout(Duration::from_secs(5), first_run)
                .await
                .expect("read suspend timeout")
                .expect("read suspend join");
            assert_eq!(fs, StatusCode::OK, "fb={fb}");

            let read_4k = make_lines(4096);
            assert!(read_4k.len() >= 4096 && read_4k.len() < 4600);
            let padding = "x".repeat(10_240);
            let tn_xml = format!(
                "<task-notification><task-id>task-read-10k</task-id><status>completed</status><summary>read done {padding}</summary></task-notification>"
            );
            assert!(tn_xml.len() > 10_240);
            let raw_tool = format!("{read_4k}\n\n{}\n", four_line_reminder(&tn_xml));
            let (_, expected_blks) = extract_trailing_tool_task_notifications(&raw_tool);
            assert_eq!(expected_blks.len(), 1);
            let block_id = expected_blks[0].block_id.clone();

            let engine_res = engine.clone();
            let hdr = hdr_for(sid);
            let resume_run = tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine_res,
                    hdr,
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [
                            {"role": "user", "content": "start read with trailing notice"},
                            {"role": "assistant", "content": ""},
                            {"role": "tool", "tool_call_id": openai_id, "content": raw_tool}
                        ]
                    }),
                    ClientAbort::new(),
                    "rid-wo031-tn-read-2",
                )
                .await
            });
            let resp = tokio::time::timeout(Duration::from_secs(5), parked_rx)
                .await
                .expect("read parked resp timeout")
                .expect("read parked resp rx");
            assert!(!resp.is_error);
            assert_eq!(resp.content.len(), 2, "content={:?}", resp.content);
            let main_text = resp.content[0]["text"].as_str().unwrap_or("");
            let notice_text = resp.content[1]["text"].as_str().unwrap_or("");
            assert_eq!(main_text, read_4k);
            assert!(
                notice_text.contains("[SYSTEM NOTIFICATION - BACKGROUND TASK EVENT]"),
                "notice_text={notice_text}"
            );
            assert!(notice_text.contains("task_id=task-read-10k"));
            assert!(notice_text.contains("status=completed"));
            assert!(notice_text.contains(&format!("[task-notification block={block_id}]")));
            assert!(
                main_text.len() + notice_text.len() <= 8192,
                "total bytes={} > 8192",
                main_text.len() + notice_text.len()
            );

            let rec = engine
                .task_ledger
                .find("task-read-10k")
                .expect("task-read-10k ledger record");
            assert_eq!(rec.status, "completed");
            let ctx_file = molten_core::context_store::context_dir_for(tmp.path(), sid)
                .expect("context dir")
                .join(format!("{block_id}.txt"));
            assert!(ctx_file.exists(), "missing {}", ctx_file.display());
            let ctx_read = engine
                .context_store
                .read_context_block_response(sid, &json!({"block_id": block_id}));
            assert!(!ctx_read.is_error, "ctx_read={}", ctx_read.text);
            assert!(ctx_read.text.contains("task-read-10k"));
            assert!(
                turn.inner
                    .lock()
                    .unwrap()
                    .delivered_notice_ids
                    .contains(&block_id)
            );

            if let Some(tx) = releases.remove(&1) {
                let _ = tx.send(());
            }
            let (rs, rb, _) = tokio::time::timeout(Duration::from_secs(5), resume_run)
                .await
                .expect("read resume timeout")
                .expect("read resume join");
            assert_eq!(rs, StatusCode::OK, "rb={rb}");
        }

        // 2) Concurrent 16 KiB Read (with trailing notice) + 120 B Grep -> notice goes to Grep.
        {
            let sid = "sess-wo031-tn-conc";
            let (driver, mut started_rx, mut releases) = MultiGateDriver::new(&[sid], &[1]);
            let tmp = TempDir::new().expect("tempdir");
            let (engine, _pool) =
                spatiotemporal_03_4_make_engine(tmp.path(), MoltenConfig::default(), driver);

            let engine_bg = engine.clone();
            let first_run = tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine_bg,
                    BTreeMap::new(),
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [{"role": "user", "content": "start concurrent read and grep"}]
                    }),
                    ClientAbort::new(),
                    "rid-wo031-tn-conc-1",
                )
                .await
            });
            assert_eq!(
                recv_timed(&mut started_rx, "tn conc started 1").await,
                Some(1)
            );
            let turn = spatiotemporal_03_4_wait_active_turn(&engine, sid).await;
            let (read_call, read_rx) = ParkedMcpCall::new(
                Some("req-wo031-tn-c-read".to_string()),
                "Read".to_string(),
                json!({"file_path": "/tmp/big.rs"}),
            );
            let (grep_call, grep_rx) = ParkedMcpCall::new(
                Some("req-wo031-tn-c-grep".to_string()),
                "Grep".to_string(),
                json!({"pattern": "needle"}),
            );
            let read_id = read_call.openai_id.clone();
            let grep_id = grep_call.openai_id.clone();
            {
                let mut inner = turn.inner.lock().unwrap();
                inner.pending.push(read_call);
                inner.pending.push(grep_call);
            }
            engine.suspend_turn(&turn);
            let (fs, fb, _) = tokio::time::timeout(Duration::from_secs(5), first_run)
                .await
                .expect("conc suspend timeout")
                .expect("conc suspend join");
            assert_eq!(fs, StatusCode::OK, "fb={fb}");

            let read_16k = make_lines(16_384);
            assert!(read_16k.len() >= 16_384 && read_16k.len() < 17_000);
            let grep_120 = "g".repeat(120);
            let tn_xml = "<task-notification><task-id>task-conc-2</task-id><status>completed</status><summary>conc done</summary></task-notification>";
            let raw_read = format!("{read_16k}\n\n{}\n", four_line_reminder(tn_xml));

            let engine_res = engine.clone();
            let hdr = hdr_for(sid);
            let grep_120_payload = grep_120.clone();
            let resume_run = tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine_res,
                    hdr,
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [
                            {"role": "user", "content": "start concurrent read and grep"},
                            {"role": "assistant", "content": ""},
                            {"role": "tool", "tool_call_id": read_id, "content": raw_read},
                            {"role": "tool", "tool_call_id": grep_id, "content": grep_120_payload}
                        ]
                    }),
                    ClientAbort::new(),
                    "rid-wo031-tn-conc-2",
                )
                .await
            });
            let read_resp = tokio::time::timeout(Duration::from_secs(5), read_rx)
                .await
                .expect("conc read resp timeout")
                .expect("conc read resp rx");
            let grep_resp = tokio::time::timeout(Duration::from_secs(5), grep_rx)
                .await
                .expect("conc grep resp timeout")
                .expect("conc grep resp rx");
            assert_eq!(read_resp.content.len(), 1, "read={:?}", read_resp.content);
            assert_eq!(
                read_resp.content[0]["text"].as_str(),
                Some(read_16k.as_str())
            );
            assert_eq!(grep_resp.content.len(), 2, "grep={:?}", grep_resp.content);
            let grep_main = grep_resp.content[0]["text"].as_str().unwrap_or("");
            let grep_notice = grep_resp.content[1]["text"].as_str().unwrap_or("");
            assert_eq!(grep_main, grep_120);
            assert!(
                grep_notice.contains("[SYSTEM NOTIFICATION - BACKGROUND TASK EVENT]")
                    && grep_notice.contains("task_id=task-conc-2"),
                "grep_notice={grep_notice}"
            );
            assert!(
                grep_main.len() + grep_notice.len() < 2048,
                "grep total bytes={}",
                grep_main.len() + grep_notice.len()
            );
            assert_eq!(
                engine.task_ledger.find("task-conc-2").map(|r| r.status),
                Some("completed".to_string())
            );

            if let Some(tx) = releases.remove(&1) {
                let _ = tx.send(());
            }
            let (rs, rb, _) = tokio::time::timeout(Duration::from_secs(5), resume_run)
                .await
                .expect("conc resume timeout")
                .expect("conc resume join");
            assert_eq!(rs, StatusCode::OK, "rb={rb}");
        }

        // 3) Agent launch handle with trailing completed task notification.
        {
            let sid = "sess-wo031-tn-agent";
            let (driver, mut started_rx, mut releases) = MultiGateDriver::new(&[sid], &[1]);
            let tmp = TempDir::new().expect("tempdir");
            let (engine, _pool) =
                spatiotemporal_03_4_make_engine(tmp.path(), MoltenConfig::default(), driver);
            let agent_out_path = tmp.path().join("agent-task-789.output");
            std::fs::write(&agent_out_path, "agent boot\n").expect("write agent output");

            let engine_bg = engine.clone();
            let first_run = tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine_bg,
                    BTreeMap::new(),
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [{"role": "user", "content": "launch background agent"}]
                    }),
                    ClientAbort::new(),
                    "rid-wo031-tn-agent-1",
                )
                .await
            });
            assert_eq!(
                recv_timed(&mut started_rx, "tn agent started 1").await,
                Some(1)
            );
            let turn = spatiotemporal_03_4_wait_active_turn(&engine, sid).await;
            let (agent_call, agent_rx) = ParkedMcpCall::new(
                Some("req-wo031-tn-agent".to_string()),
                "Agent".to_string(),
                json!({"prompt": "work"}),
            );
            let agent_id_call = agent_call.openai_id.clone();
            turn.inner.lock().unwrap().pending.push(agent_call);
            engine.suspend_turn(&turn);
            let (fs, fb, _) = tokio::time::timeout(Duration::from_secs(5), first_run)
                .await
                .expect("agent suspend timeout")
                .expect("agent suspend join");
            assert_eq!(fs, StatusCode::OK, "fb={fb}");

            let agent_handle = format!(
                "Async agent launched successfully.\nagentId: agent-sub-789 (internal ID)\noutput_file: {}",
                agent_out_path.display()
            );
            let tn_done = "<task-notification><task-id>task-done-456</task-id><status>completed</status><summary>prior done</summary></task-notification>";
            let raw_agent = format!("{agent_handle}\n\n{}\n", four_line_reminder(tn_done));

            let engine_res = engine.clone();
            let hdr = hdr_for(sid);
            let resume_run = tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine_res,
                    hdr,
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [
                            {"role": "user", "content": "launch background agent"},
                            {"role": "assistant", "content": ""},
                            {"role": "tool", "tool_call_id": agent_id_call, "content": raw_agent}
                        ]
                    }),
                    ClientAbort::new(),
                    "rid-wo031-tn-agent-2",
                )
                .await
            });
            let resp = tokio::time::timeout(Duration::from_secs(5), agent_rx)
                .await
                .expect("agent resp timeout")
                .expect("agent resp rx");
            assert!(!resp.is_error);
            assert_eq!(resp.content.len(), 2, "agent={:?}", resp.content);
            let handle_json: Value =
                serde_json::from_str(resp.content[0]["text"].as_str().unwrap_or(""))
                    .expect("agent handle json");
            assert_eq!(handle_json["status"], json!("running"));
            assert_eq!(handle_json["kind"], json!("agent"));
            assert_eq!(handle_json["task_id"], json!("agent-task-789"));
            assert_eq!(handle_json["agent_id"], json!("agent-sub-789"));
            let notice_text = resp.content[1]["text"].as_str().unwrap_or("");
            assert!(
                notice_text.contains("[SYSTEM NOTIFICATION - BACKGROUND TASK EVENT]")
                    && notice_text.contains("task_id=task-done-456")
                    && notice_text.contains("status=completed"),
                "notice_text={notice_text}"
            );

            let agent_rec = engine
                .task_ledger
                .find("agent-task-789")
                .expect("agent-task-789 ledger record");
            assert_eq!(agent_rec.status, "running");
            assert_eq!(agent_rec.kind, "agent");
            assert_eq!(agent_rec.agent_id.as_deref(), Some("agent-sub-789"));
            let done_rec = engine
                .task_ledger
                .find("task-done-456")
                .expect("task-done-456 ledger record");
            assert_eq!(done_rec.status, "completed");

            if let Some(tx) = releases.remove(&1) {
                let _ = tx.send(());
            }
            let (rs, rb, _) = tokio::time::timeout(Duration::from_secs(5), resume_run)
                .await
                .expect("agent resume timeout")
                .expect("agent resume join");
            assert_eq!(rs, StatusCode::OK, "rb={rb}");
        }

        // 4) queued-user interrupt during tool_resume keeps trailing tool notice in ledger and deferred_notices.
        {
            let sid = "sess-wo031-tn-intr";
            let (driver, mut started_rx, mut releases) = MultiGateDriver::new(&[sid], &[1, 2]);
            let tmp = TempDir::new().expect("tempdir");
            let (engine, _pool) =
                spatiotemporal_03_4_make_engine(tmp.path(), MoltenConfig::default(), driver);

            let engine_bg = engine.clone();
            let first_run = tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine_bg,
                    BTreeMap::new(),
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [{"role": "user", "content": "start interrupt with notice"}]
                    }),
                    ClientAbort::new(),
                    "rid-wo031-tn-intr-1",
                )
                .await
            });
            assert_eq!(
                recv_timed(&mut started_rx, "tn intr started 1").await,
                Some(1)
            );
            let turn = spatiotemporal_03_4_wait_active_turn(&engine, sid).await;
            let (parked, parked_rx) = ParkedMcpCall::new(
                Some("req-wo031-tn-intr".to_string()),
                "Read".to_string(),
                json!({"file_path": "/tmp/intr.rs"}),
            );
            let openai_id = parked.openai_id.clone();
            turn.inner.lock().unwrap().pending.push(parked);
            engine.suspend_turn(&turn);
            let (fs, fb, _) = tokio::time::timeout(Duration::from_secs(5), first_run)
                .await
                .expect("intr suspend timeout")
                .expect("intr suspend join");
            assert_eq!(fs, StatusCode::OK, "fb={fb}");

            let tn_intr = "<task-notification><task-id>task-intr-999</task-id><status>completed</status><summary>intr done</summary></task-notification>";
            let raw_tool = format!("clean intr output\n\n{}\n", four_line_reminder(tn_intr));
            let (_, expected_blks) = extract_trailing_tool_task_notifications(&raw_tool);
            assert_eq!(expected_blks.len(), 1);
            let block_id = expected_blks[0].block_id.clone();
            let pointer = format!("[task-notification block={block_id}]");

            let engine_res = engine.clone();
            let hdr = hdr_for(sid);
            let resume_run = tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine_res,
                    hdr,
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [
                            {"role": "user", "content": "start interrupt with notice"},
                            {"role": "assistant", "content": ""},
                            {"role": "tool", "tool_call_id": openai_id, "content": raw_tool},
                            {"role": "user", "content": "queued follow-up interrupts turn"}
                        ]
                    }),
                    ClientAbort::new(),
                    "rid-wo031-tn-intr-2",
                )
                .await
            });
            let resp = tokio::time::timeout(Duration::from_secs(5), parked_rx)
                .await
                .expect("intr resp timeout")
                .expect("intr resp rx");
            assert!(!resp.is_error);
            assert_eq!(resp.content.len(), 1, "intr={:?}", resp.content);
            assert_eq!(resp.content[0]["text"].as_str(), Some("clean intr output"));
            assert_eq!(
                engine.task_ledger.find("task-intr-999").map(|r| r.status),
                Some("completed".to_string())
            );
            let ctx_file = molten_core::context_store::context_dir_for(tmp.path(), sid)
                .expect("intr context dir")
                .join(format!("{block_id}.txt"));
            assert!(ctx_file.exists(), "missing {}", ctx_file.display());
            {
                let inner = turn.inner.lock().unwrap();
                assert!(inner.interrupt.is_some(), "expected queued-user interrupt");
                assert!(
                    inner.deferred_notices.contains(&pointer),
                    "deferred_notices={:?}",
                    inner.deferred_notices
                );
                assert!(
                    !inner.delivered_notice_ids.contains(&block_id),
                    "delivered_notice_ids={:?}",
                    inner.delivered_notice_ids
                );
            }

            if let Some(tx) = releases.remove(&1) {
                let _ = tx.send(());
            }
            if let Some(tx) = releases.remove(&2) {
                let _ = tx.send(());
            }
            let (rs, rb, _) = tokio::time::timeout(Duration::from_secs(5), resume_run)
                .await
                .expect("intr resume timeout")
                .expect("intr resume join");
            assert_eq!(rs, StatusCode::OK, "rb={rb}");
        }
    }

    type Wo031Hook = Box<dyn FnOnce(&str) + Send>;
    type Wo031PromptHook = Box<dyn FnOnce(&str, &UpdateCallback) + Send>;

    struct Wo031TargetDriver {
        new_ids: Mutex<VecDeque<String>>,
        load_results: Mutex<VecDeque<Result<OpenedSession, DriverError>>>,
        set_model_results: Mutex<VecDeque<Result<(), DriverError>>>,
        prompt_results: Mutex<VecDeque<Result<PromptOutcome, DriverError>>>,
        models: Vec<ModelEntry>,
        new_calls: AtomicUsize,
        cancel_calls: Mutex<Vec<String>>,
        close_calls: Mutex<Vec<String>>,
        prompt_texts: Mutex<Vec<String>>,
        on_new: Mutex<VecDeque<Wo031Hook>>,
        on_set_model: Mutex<VecDeque<Wo031Hook>>,
        on_prompt: Mutex<VecDeque<Wo031PromptHook>>,
    }

    impl Wo031TargetDriver {
        fn new(ids: &[&str], models: Vec<ModelEntry>) -> Arc<Self> {
            Arc::new(Self {
                new_ids: Mutex::new(ids.iter().map(|s| (*s).to_string()).collect()),
                load_results: Mutex::new(VecDeque::new()),
                set_model_results: Mutex::new(VecDeque::new()),
                prompt_results: Mutex::new(VecDeque::new()),
                models,
                new_calls: AtomicUsize::new(0),
                cancel_calls: Mutex::new(Vec::new()),
                close_calls: Mutex::new(Vec::new()),
                prompt_texts: Mutex::new(Vec::new()),
                on_new: Mutex::new(VecDeque::new()),
                on_set_model: Mutex::new(VecDeque::new()),
                on_prompt: Mutex::new(VecDeque::new()),
            })
        }

        fn push_new_hook(&self, hook: Wo031Hook) {
            self.on_new.lock().unwrap().push_back(hook);
        }

        fn push_set_model_hook(&self, hook: Wo031Hook) {
            self.on_set_model.lock().unwrap().push_back(hook);
        }

        fn push_prompt_hook(&self, hook: Wo031PromptHook) {
            self.on_prompt.lock().unwrap().push_back(hook);
        }

        fn push_load_result(&self, res: Result<OpenedSession, DriverError>) {
            self.load_results.lock().unwrap().push_back(res);
        }

        fn push_set_model_result(&self, res: Result<(), DriverError>) {
            self.set_model_results.lock().unwrap().push_back(res);
        }

        fn push_prompt_result(&self, res: Result<PromptOutcome, DriverError>) {
            self.prompt_results.lock().unwrap().push_back(res);
        }

        fn default_ok_outcome() -> Result<PromptOutcome, DriverError> {
            Ok(PromptOutcome {
                response: "target-ok".to_string(),
                stop_reason: Some("end_turn".to_string()),
                usage: None,
                image_direct_supported: None,
            })
        }
    }

    impl ReasoningDriver for Wo031TargetDriver {
        fn kind(&self) -> UpstreamKind {
            UpstreamKind::Acp
        }

        fn display_name(&self) -> &'static str {
            "wo031-target"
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
            let models = self.models.clone();
            Box::pin(async move { Ok(models) })
        }

        fn new_session<'life0, 'async_trait>(
            &'life0 self,
            _opts: SessionOpenOptions,
        ) -> Pin<Box<dyn Future<Output = Result<OpenedSession, DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            self.new_calls.fetch_add(1, Ordering::SeqCst);
            let sid = self
                .new_ids
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| "sess-wo031-target-default".to_string());
            let models = self.models.clone();
            let hook = self.on_new.lock().unwrap().pop_front();
            Box::pin(async move {
                if let Some(h) = hook {
                    h(&sid);
                }
                Ok(OpenedSession {
                    session_id: sid,
                    models,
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
            let models = self.models.clone();
            let res = self
                .load_results
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(Ok(OpenedSession {
                    session_id: sid,
                    models,
                }));
            Box::pin(async move { res })
        }

        fn set_model<'life0, 'life1, 'life2, 'async_trait>(
            &'life0 self,
            session_id: &'life1 str,
            _model: &'life2 str,
        ) -> Pin<Box<dyn Future<Output = Result<(), DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            'life2: 'async_trait,
            Self: 'async_trait,
        {
            let sid = session_id.to_string();
            let hook = self.on_set_model.lock().unwrap().pop_front();
            let res = self
                .set_model_results
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(Ok(()));
            Box::pin(async move {
                if let Some(h) = hook {
                    h(&sid);
                }
                res
            })
        }

        fn prompt<'life0, 'life1, 'async_trait>(
            &'life0 self,
            session_id: &'life1 str,
            blocks: Vec<PromptBlock>,
            _timeout_ms: u64,
            on_update: UpdateCallback,
        ) -> Pin<Box<dyn Future<Output = Result<PromptOutcome, DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            let joined = blocks
                .iter()
                .map(|b| format!("{b:?}"))
                .collect::<Vec<_>>()
                .join("\n");
            self.prompt_texts.lock().unwrap().push(joined);
            let sid = session_id.to_string();
            let hook = self.on_prompt.lock().unwrap().pop_front();
            let res = self
                .prompt_results
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(Self::default_ok_outcome);
            Box::pin(async move {
                if let Some(h) = hook {
                    h(&sid, &on_update);
                }
                res
            })
        }

        fn cancel(&self, session_id: &str) {
            self.cancel_calls
                .lock()
                .unwrap()
                .push(session_id.to_string());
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
            self.close_calls
                .lock()
                .unwrap()
                .push(session_id.to_string());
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

    fn wo_03_1_make_engine_with_wait(
        dir: &std::path::Path,
        ready_wait_ms: u64,
        models: Vec<ModelEntry>,
        driver: Arc<dyn ReasoningDriver>,
    ) -> (Arc<TurnEngine>, Arc<McpPoolManager>, Arc<BackendSlot>) {
        let dir_buf = dir.to_path_buf();
        let mut cfg = MoltenConfig::default();
        cfg.acp.mcp_ready_wait_ms = Some(ready_wait_ms);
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
                mcp_ready_wait_ms: ready_wait_ms,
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
        slot.set_models(models);
        let engine = TurnEngine::new_with_slots(
            cfg,
            dir_buf.clone(),
            vec![slot.clone()],
            None,
            book,
            task_ledger,
            context_store,
            Some(mcp_pool.clone()),
            trace_recorder,
            logger,
        );
        engine.set_plane_bindings(Arc::new(SessionPlaneBindings::new(&dir_buf)));
        (engine, mcp_pool, slot)
    }

    fn wo_03_1_reminder_notice(task_id: &str, status: &str, summary: &str) -> String {
        format!(
            "<system-reminder>\n[SYSTEM NOTIFICATION - NOT USER INPUT]\n<task-notification><task-id>{task_id}</task-id><status>{status}</status><summary>{summary}</summary></task-notification>\n</system-reminder>"
        )
    }

    fn wo_03_1_assert_block_rehydrates_with_scope(
        dir: &std::path::Path,
        owner_sid: &str,
        scope_sid: &str,
        vault: &SessionVaultStore,
        secret: &str,
    ) {
        let ctx_dir =
            molten_core::context_store::context_dir_for(dir, owner_sid).expect("context dir");
        let files: Vec<PathBuf> = std::fs::read_dir(&ctx_dir)
            .expect("read context dir")
            .filter_map(|e| e.ok().map(|entry| entry.path()))
            .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("txt"))
            .collect();
        assert!(
            !files.is_empty(),
            "expected persisted context block in {}",
            ctx_dir.display()
        );
        let mut matched = false;
        for file in files {
            let content = std::fs::read_to_string(&file).expect("read context block");
            assert!(
                !content.contains(secret),
                "secret leaked in {}: {content}",
                file.display()
            );
            if content.contains("$MOLTEN_VAULT_") {
                let mut payload = json!({ "content": content });
                let count = vault.rehydrate_outbound_json(scope_sid, &mut payload);
                if count >= 1
                    && payload["content"]
                        .as_str()
                        .is_some_and(|s| s.contains(secret))
                {
                    matched = true;
                }
            }
        }
        assert!(
            matched,
            "no context block under {owner_sid} rehydrated secret under vault scope {scope_sid}"
        );
    }

    #[test]
    fn wo_03_1_resumed_notice_truncation_and_extract_filters_non_notice() {
        let long_summary = "s".repeat(RESUMED_NOTICE_SUMMARY_MAX_BYTES + 80);
        let notice_text = wo_03_1_reminder_notice("task-long-448", "completed", &long_summary);
        let non_notice = "<system-reminder>plain reminder note</system-reminder>";
        let messages = vec![
            json!({"role": "user", "content": "prior prompt"}),
            json!({"role": "assistant", "content": ""}),
            json!({
                "role": "user",
                "content": format!("{non_notice}\n{notice_text}")
            }),
        ];
        let extracted = extract_resumed_notices(&messages, 1, &HashSet::new());
        assert_eq!(extracted.len(), 1, "extracted={extracted:?}");
        assert_eq!(extracted[0].task_id.as_deref(), Some("task-long-448"));
        assert_eq!(extracted[0].status.as_deref(), Some("completed"));
        assert!(
            extracted[0].summary.ends_with("…"),
            "summary={:?}",
            extracted[0].summary
        );
        assert!(
            !extracted[0].summary.contains("__mutated__"),
            "summary={:?}",
            extracted[0].summary
        );
    }

    #[tokio::test]
    async fn wo_03_1_new_with_slots_empty_dir_and_pool_interceptor_chain() {
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path().to_path_buf();
        let cfg = MoltenConfig::default();
        let drv = Wo031TargetDriver::new(&[], spatiotemporal_03_4_models());
        let logger = Arc::new(RequestLogger::new(&dir));
        let book = Arc::new(BranchBook::new(&dir));
        let task_ledger = Arc::new(TaskLedger::new(&dir));
        let context_store = Arc::new(ContextStore::new(&dir, None, None, None));
        let trace_recorder = Arc::new(TraceRecorder::from_acp_config(&cfg.acp, &dir));
        let mcp_pool = McpPoolManager::new(
            McpPoolManagerConfig {
                dir: dir.clone(),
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
        let slot =
            BackendSlot::from_named_driver("acp", &cfg, &dir, drv, true, Vec::new(), None, None);
        let engine = TurnEngine::new_with_slots(
            cfg,
            PathBuf::new(),
            vec![slot],
            None,
            book,
            task_ledger,
            context_store,
            Some(mcp_pool.clone()),
            trace_recorder,
            logger,
        );
        assert!(engine.vault_store().is_some());
        let before = engine.interceptors_health();
        assert_eq!(before["interceptors"].as_u64(), Some(1), "before={before}");

        let tools = vec![json!({"name": "Read", "description": "read"})];
        let handle = mcp_pool.acquire_mcp_pool_for_backend("acp", false, "harness", &tools);
        mcp_pool.attach_session_mcp("sess-int-454", &handle.token, &tools, None, None);
        let (st, resp) = tokio::time::timeout(
            Duration::from_millis(500),
            mcp_pool.handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "name": "Read",
                    "arguments": {
                        "file_path": "$MOLTEN_VAULT_0000000000000099"
                    }
                }),
            ),
        )
        .await
        .expect("pool interceptor short-circuit timeout");
        assert_eq!(st, StatusCode::OK);
        assert_eq!(resp["isError"].as_bool(), Some(true), "resp={resp}");
        let log_text = std::fs::read_to_string(engine.logger.log_path()).expect("read log");
        assert!(
            log_text.contains("\"how\":\"mcp_short_circuit\""),
            "expected interceptor short-circuit log, log={log_text}"
        );
        let after = engine.interceptors_health();
        assert!(after["calls"].as_u64().unwrap_or(0) >= 1, "after={after}");
        assert!(
            after["shortCircuits"].as_u64().unwrap_or(0) >= 1,
            "after={after}"
        );
    }

    #[test]
    fn wo_03_1_scrub_replay_value_uses_session_policy_and_recurses_arrays() {
        let vault = SessionVaultStore::new();
        let secret = "Bearer synthetic-scrub-token-0123456789";
        vault.set_session_policy(
            "sess-exempt",
            molten_core::vault::SessionVaultPolicy {
                enabled: true,
                exempt_tools: vec!["failover_replay".to_string()],
            },
        );
        let mut exempt_val = json!({"role": "user", "content": format!("hdr {secret}")});
        TurnEngine::scrub_replay_value(&vault, "sess-exempt", "failover_replay", &mut exempt_val);
        assert_eq!(
            exempt_val["content"].as_str(),
            Some(format!("hdr {secret}").as_str())
        );

        let mut array_val = json!({
            "role": "user",
            "content": [{"type": "text", "text": format!("nested {secret}")}]
        });
        TurnEngine::scrub_replay_value(&vault, "sess-active", "failover_replay", &mut array_val);
        let scrubbed = array_val["content"][0]["text"].as_str().unwrap_or("");
        assert!(!scrubbed.contains(secret), "scrubbed={scrubbed}");
        assert!(scrubbed.contains("$MOLTEN_VAULT_"), "scrubbed={scrubbed}");
    }

    #[test]
    fn wo_03_1_gemini_routable_and_resolve_backend_model_auto_effort() {
        let tmp = TempDir::new().expect("tempdir");
        let models = vec![
            ModelEntry {
                id: "custom-only-low".to_string(),
                name: "Custom Low".to_string(),
            },
            ModelEntry {
                id: "custom-only-high".to_string(),
                name: "Custom High".to_string(),
            },
        ];
        let drv = Wo031TargetDriver::new(&[], models.clone());
        let (engine, _pool, _slot) = wo_03_1_make_engine_with_wait(tmp.path(), 0, models, drv);

        assert!(!engine.is_gemini_api_routable_model(""));
        assert!(!engine.is_gemini_api_routable_model("   "));
        assert!(!engine.is_gemini_api_routable_model("molten/"));

        if let Ok(mut cached) = engine.models.lock() {
            cached.push(ModelEntry {
                id: "cached-alt-model".to_string(),
                name: "Cached Alt".to_string(),
            });
        }
        assert!(engine.is_gemini_api_routable_model("cached-alt-model"));
        assert!(engine.is_gemini_api_routable_model("molten/cached-alt-model"));

        assert_eq!(
            engine
                .resolve_backend_model("acp/auto", None)
                .map(|(s, m)| (s.id.clone(), m.id)),
            Some(("acp".to_string(), "custom-only-high".to_string()))
        );
        assert_eq!(
            engine
                .resolve_backend_model("acp/DEFAULT", None)
                .map(|(s, m)| (s.id.clone(), m.id)),
            Some(("acp".to_string(), "custom-only-high".to_string()))
        );
        assert_eq!(
            engine
                .resolve_backend_model("acp/custom-only", Some("high"))
                .map(|(_, m)| m.id),
            Some("custom-only-high".to_string())
        );
        assert_eq!(
            engine
                .resolve_backend_model("acp/custom-only", Some("low"))
                .map(|(_, m)| m.id),
            Some("custom-only-low".to_string())
        );
    }

    #[tokio::test]
    async fn wo_03_1_gemini_api_fallback_routes_when_client_present() {
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path().to_path_buf();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock gemini listener");
        let addr = listener.local_addr().expect("listener addr");
        let server_task = tokio::spawn(async move {
            for _ in 0..2 {
                let Ok(Ok((mut sock, _))) =
                    tokio::time::timeout(Duration::from_secs(3), listener.accept()).await
                else {
                    break;
                };
                {
                    use tokio::io::{AsyncReadExt, AsyncWriteExt};
                    let mut buf = [0u8; 4096];
                    let _ = tokio::time::timeout(Duration::from_secs(1), sock.read(&mut buf)).await;
                    let req = String::from_utf8_lossy(&buf);
                    let resp_body = if req.contains("GET /v1beta/models") {
                        json!({"models": [{"name": "models/gemini-2.5-pro", "supportedGenerationMethods": ["generateContent"]}]}).to_string()
                    } else {
                        json!({"candidates": [{"content": {"parts": [{"text": "gem-ok"}]}, "finishReason": "STOP"}]}).to_string()
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                        resp_body.len(),
                        resp_body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.flush().await;
                }
            }
        });

        let drv = Wo031TargetDriver::new(&[], spatiotemporal_03_4_models());
        let mut cfg = MoltenConfig::default();
        cfg.acp.mcp_ready_wait_ms = Some(0);
        cfg.acp.mcp_ready_retries = 0;
        cfg.min_interval_ms = 0;
        cfg.jitter_ms = 0;
        let logger = Arc::new(RequestLogger::new(&dir));
        let book = Arc::new(BranchBook::new(&dir));
        let task_ledger = Arc::new(TaskLedger::new(&dir));
        let context_store = Arc::new(ContextStore::new(&dir, None, None, None));
        let mcp_pool = McpPoolManager::new(
            McpPoolManagerConfig {
                dir: dir.clone(),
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
        let slot =
            BackendSlot::from_named_driver("acp", &cfg, &dir, drv, true, Vec::new(), None, None);
        slot.set_models(spatiotemporal_03_4_models());
        let gem = GeminiApiClient::new(
            format!("http://{addr}"),
            "test-placeholder".to_string(),
            1000,
        );
        let engine = TurnEngine::new_with_slots(
            cfg,
            dir.clone(),
            vec![slot],
            Some(gem),
            book,
            task_ledger,
            context_store,
            Some(mcp_pool),
            Arc::new(TraceRecorder::from_acp_config(
                &MoltenConfig::default().acp,
                &dir,
            )),
            logger,
        );
        let (st, body, _) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({
                "model": "gemini-2.5-pro",
                "stream": false,
                "messages": [{"role": "user", "content": "hi gemini"}]
            }),
            ClientAbort::new(),
            "rid-wo031-m510",
        )
        .await;
        server_task.abort();
        assert_ne!(
            st,
            StatusCode::BAD_REQUEST,
            "should route via gemini_api, body={body}"
        );
        assert_eq!(st, StatusCode::OK, "body={body}");
    }

    #[tokio::test]
    async fn wo_03_1_attempt_failover_switch_empty_old_session_succeeds() {
        let tmp = TempDir::new().expect("tempdir");
        let d1 = Wo031TargetDriver::new(&["sess-fo-1"], spatiotemporal_03_4_models());
        let d2 = Wo031TargetDriver::new(&["sess-fo-2"], spatiotemporal_03_4_models());
        let (engine, pool, slot1) = make_wo_03_4_two_slot_engine(
            tmp.path(),
            MoltenConfig::default(),
            d1,
            d2,
            vec!["slot2".to_string()],
        );
        let slot2 = engine.backends[1].clone();
        let model = ResolvedModel {
            id: "mock-model".to_string(),
            base: "mock-model".to_string(),
            effort: "high".to_string(),
        };
        let mut cands = vec![(slot2, model)].into_iter();
        let aborted = AtomicBool::new(false);
        let body =
            json!({"model": "mock-model", "messages": [{"role": "user", "content": "hello"}]});
        let outcome = tokio::time::timeout(
            Duration::from_secs(3),
            engine.attempt_failover_switch(
                &slot1,
                &DriverError::Timeout("timeout".to_string()),
                "",
                &mut cands,
                &[],
                &body,
                false,
                None,
                &MediaBudgets::default(),
                false,
                true,
                &aborted,
                "rid-wo031-m475",
                &pool,
            ),
        )
        .await
        .expect("failover timeout");
        match outcome {
            FailoverSwitchOutcome::Switched(ctx) => {
                assert_eq!(ctx.slot.id, "slot2");
                assert_eq!(ctx.session_id, "sess-fo-2");
            }
            FailoverSwitchOutcome::Exhausted => panic!("expected Switched, got Exhausted"),
            FailoverSwitchOutcome::Fatal(e) => panic!("expected Switched, got Fatal({e})"),
        }
    }

    #[tokio::test]
    async fn wo_03_1_open_stateful_session_abort_cancels_and_cleans_busy() {
        // Abort right after new_session returns (m476).
        {
            let tmp = TempDir::new().expect("tempdir");
            let drv = Wo031TargetDriver::new(&["sess-open-m476"], spatiotemporal_03_4_models());
            let aborted = Arc::new(AtomicBool::new(false));
            let ab_hook = aborted.clone();
            drv.push_new_hook(Box::new(move |_| ab_hook.store(true, Ordering::Release)));
            let (engine, _pool, slot) = wo_03_1_make_engine_with_wait(
                tmp.path(),
                0,
                spatiotemporal_03_4_models(),
                drv.clone(),
            );
            let body =
                json!({"model": "mock-model", "messages": [{"role": "user", "content": "hi"}]});
            let cp = control_plane_for(&body, false);
            let res = tokio::time::timeout(
                Duration::from_secs(3),
                engine.open_stateful_session(
                    &slot,
                    &body,
                    None,
                    &cp,
                    "mock-model",
                    None,
                    &aborted,
                    "rid-m476",
                ),
            )
            .await
            .expect("open m476 timeout");
            assert!(matches!(res, Err(DriverError::ClientGone)), "res={res:?}");
            assert!(
                drv.cancel_calls
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|s| s == "sess-open-m476")
            );
            assert!(
                !engine
                    .busy_sessions
                    .lock()
                    .unwrap()
                    .contains("sess-open-m476")
            );
        }

        // Abort right after set_model returns removes busy and discards session (m479, m481).
        {
            let tmp = TempDir::new().expect("tempdir");
            let drv = Wo031TargetDriver::new(&["sess-open-m479"], spatiotemporal_03_4_models());
            let aborted = Arc::new(AtomicBool::new(false));
            let ab_hook = aborted.clone();
            drv.push_set_model_hook(Box::new(move |_| ab_hook.store(true, Ordering::Release)));
            let (engine, _pool, slot) = wo_03_1_make_engine_with_wait(
                tmp.path(),
                0,
                spatiotemporal_03_4_models(),
                drv.clone(),
            );
            let body =
                json!({"model": "mock-model", "messages": [{"role": "user", "content": "hi"}]});
            let cp = control_plane_for(&body, false);
            let res = tokio::time::timeout(
                Duration::from_secs(3),
                engine.open_stateful_session(
                    &slot,
                    &body,
                    None,
                    &cp,
                    "mock-model",
                    None,
                    &aborted,
                    "rid-m479",
                ),
            )
            .await
            .expect("open m479 timeout");
            assert!(matches!(res, Err(DriverError::ClientGone)), "res={res:?}");
            assert!(
                !engine
                    .busy_sessions
                    .lock()
                    .unwrap()
                    .contains("sess-open-m479")
            );
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            loop {
                if drv
                    .close_calls
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|s| s == "sess-open-m479")
                {
                    break;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "discard_session did not close session"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }

    #[tokio::test]
    async fn wo_03_1_open_stateful_session_wait_ready_abort_cancels() {
        let tmp = TempDir::new().expect("tempdir");
        let drv = Wo031TargetDriver::new(&["sess-open-m477"], spatiotemporal_03_4_models());
        let (opened_tx, mut opened_rx) = mpsc::unbounded_channel();
        drv.push_new_hook(Box::new(move |sid| {
            let _ = opened_tx.send(sid.to_string());
        }));
        let (engine, _pool, slot) = wo_03_1_make_engine_with_wait(
            tmp.path(),
            250,
            spatiotemporal_03_4_models(),
            drv.clone(),
        );
        let aborted = Arc::new(AtomicBool::new(false));
        let ab_req = aborted.clone();
        let eng = engine.clone();
        let body = wo_03_2_tool_body(vec![json!({"role": "user", "content": "hi"})]);
        let cp = control_plane_for(&body, false);
        let task = tokio::spawn(async move {
            eng.open_stateful_session(
                &slot,
                &body,
                None,
                &cp,
                "mock-model",
                None,
                &ab_req,
                "rid-m477",
            )
            .await
        });
        assert_eq!(
            recv_timed(&mut opened_rx, "m477 opened").await,
            Some("sess-open-m477".to_string())
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
        aborted.store(true, Ordering::Release);
        let res = await_timed(task, "m477 open task").await.expect("join");
        assert!(matches!(res, Err(DriverError::ClientGone)), "res={res:?}");
        assert!(
            drv.cancel_calls
                .lock()
                .unwrap()
                .iter()
                .any(|s| s == "sess-open-m477")
        );
        assert!(
            !engine
                .busy_sessions
                .lock()
                .unwrap()
                .contains("sess-open-m477")
        );
    }

    #[tokio::test]
    async fn wo_03_1_handle_ephemeral_inline_abort_clears_busy_sessions() {
        let compact_hdr = || {
            let mut h = BTreeMap::new();
            h.insert("x-deepseek-harness-compact".to_string(), "1".to_string());
            h
        };
        // Abort after new_session (m485).
        {
            let tmp = TempDir::new().expect("tempdir");
            let drv = Wo031TargetDriver::new(&["sess-eph-m485"], spatiotemporal_03_4_models());
            let abort = ClientAbort::new();
            let ab_hook = abort.clone();
            drv.push_new_hook(Box::new(move |_| ab_hook.abort()));
            let (engine, _pool, _slot) = wo_03_1_make_engine_with_wait(
                tmp.path(),
                0,
                spatiotemporal_03_4_models(),
                drv.clone(),
            );
            let _ = wo_03_2_send_chat_with_body(
                &engine,
                compact_hdr(),
                json!({"model": "mock-model", "stream": false, "messages": [{"role": "user", "content": "compact"}]}),
                abort,
                "rid-wo031-m485",
            )
            .await;
            assert!(
                !engine
                    .busy_sessions
                    .lock()
                    .unwrap()
                    .contains("sess-eph-m485")
            );
            assert!(
                drv.cancel_calls
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|s| s == "sess-eph-m485")
            );
        }
        // Abort after set_model (m487).
        {
            let tmp = TempDir::new().expect("tempdir");
            let drv = Wo031TargetDriver::new(&["sess-eph-m487"], spatiotemporal_03_4_models());
            let abort = ClientAbort::new();
            let ab_hook = abort.clone();
            drv.push_set_model_hook(Box::new(move |_| ab_hook.abort()));
            let (engine, _pool, _slot) = wo_03_1_make_engine_with_wait(
                tmp.path(),
                0,
                spatiotemporal_03_4_models(),
                drv.clone(),
            );
            let _ = wo_03_2_send_chat_with_body(
                &engine,
                compact_hdr(),
                json!({"model": "mock-model", "stream": false, "messages": [{"role": "user", "content": "compact"}]}),
                abort,
                "rid-wo031-m487",
            )
            .await;
            assert!(
                !engine
                    .busy_sessions
                    .lock()
                    .unwrap()
                    .contains("sess-eph-m487")
            );
            assert!(
                drv.cancel_calls
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|s| s == "sess-eph-m487")
            );
        }
    }

    #[tokio::test]
    async fn wo_03_1_handle_ephemeral_compaction_fallback_and_set_model_paths() {
        let compact_hdr = || {
            let mut h = BTreeMap::new();
            h.insert("x-deepseek-harness-compact".to_string(), "1".to_string());
            h
        };
        let notice_body = |msg: &str| {
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": format!("{msg}\n{}", wo_03_1_reminder_notice("task-eph", "completed", msg))}]
            })
        };

        // Fallback when MCP preload times out (m490, m492, m494).
        {
            let tmp = TempDir::new().expect("tempdir");
            let drv = Wo031TargetDriver::new(
                &["sess-eph-fb-1", "sess-eph-fb-2"],
                spatiotemporal_03_4_models(),
            );
            let (engine, _pool, _slot) = wo_03_1_make_engine_with_wait(
                tmp.path(),
                60,
                spatiotemporal_03_4_models(),
                drv.clone(),
            );
            let (st, body, _) = wo_03_2_send_chat_with_body(
                &engine,
                compact_hdr(),
                notice_body("compact fallback"),
                ClientAbort::new(),
                "rid-wo031-m490",
            )
            .await;
            assert_eq!(st, StatusCode::OK, "body={body}");
            assert_eq!(drv.new_calls.load(Ordering::SeqCst), 2);
            let log_text = std::fs::read_to_string(engine.logger.log_path()).expect("read log");
            let fb_entry = log_text
                .lines()
                .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                .find(|v| v.get("how").and_then(Value::as_str) == Some("compaction_mcp_fallback"))
                .expect("compaction_mcp_fallback log");
            assert_eq!(
                fb_entry
                    .get("compaction_mcp_fallback")
                    .and_then(Value::as_bool),
                Some(true)
            );
        }

        // Compaction context block persists under effective vault scope (m496).
        {
            let tmp = TempDir::new().expect("tempdir");
            let dir = tmp.path().to_path_buf();
            let secret = "Bearer synthetic-eph-token-0123456789";
            let drv = Wo031TargetDriver::new(&["sess-eph-child"], spatiotemporal_03_4_models());
            let (engine, _pool, _slot) =
                wo_03_1_make_engine_with_wait(&dir, 0, spatiotemporal_03_4_models(), drv.clone());
            let eng_weak = Arc::downgrade(&engine);
            drv.push_new_hook(Box::new(move |sid| {
                if let Some(eng) = eng_weak.upgrade() {
                    eng.record_subagent_parent(sid, "parent-eph-scope");
                }
            }));
            let eng_for_check = engine.clone();
            let dir_for_check = dir.clone();
            drv.push_prompt_hook(Box::new(move |sid, _| {
                let vault = eng_for_check.vault_store().expect("vault mounted");
                wo_03_1_assert_block_rehydrates_with_scope(
                    &dir_for_check,
                    sid,
                    "parent-eph-scope",
                    &vault,
                    secret,
                );
            }));
            let (st, body, _) = wo_03_2_send_chat_with_body(
                &engine,
                compact_hdr(),
                notice_body(&format!("persist {secret}")),
                ClientAbort::new(),
                "rid-wo031-m496",
            )
            .await;
            assert_eq!(st, StatusCode::OK, "body={body}");
        }

        // Abort after set_model in compaction_mcp branch (m499, m500).
        {
            let tmp = TempDir::new().expect("tempdir");
            let drv = Wo031TargetDriver::new(&["sess-eph-m499"], spatiotemporal_03_4_models());
            let abort = ClientAbort::new();
            let ab_hook = abort.clone();
            drv.push_set_model_hook(Box::new(move |_| ab_hook.abort()));
            let (engine, _pool, _slot) = wo_03_1_make_engine_with_wait(
                tmp.path(),
                0,
                spatiotemporal_03_4_models(),
                drv.clone(),
            );
            let _ = wo_03_2_send_chat_with_body(
                &engine,
                compact_hdr(),
                notice_body("abort set_model"),
                abort,
                "rid-wo031-m499",
            )
            .await;
            assert!(
                !engine
                    .busy_sessions
                    .lock()
                    .unwrap()
                    .contains("sess-eph-m499")
            );
            let log_text = std::fs::read_to_string(engine.logger.log_path()).expect("read log");
            let entry = log_text
                .lines()
                .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                .find(|v| v.get("rid").and_then(Value::as_str) == Some("rid-wo031-m499"))
                .expect("m499 log");
            assert_eq!(entry.get("status").and_then(Value::as_i64), Some(499));
        }

        // set_model Err in compaction_mcp branch (m502, m503).
        {
            let tmp = TempDir::new().expect("tempdir");
            let drv = Wo031TargetDriver::new(&["sess-eph-m502"], spatiotemporal_03_4_models());
            drv.push_set_model_result(Err(DriverError::Timeout("set_model boom".to_string())));
            let (engine, _pool, _slot) = wo_03_1_make_engine_with_wait(
                tmp.path(),
                0,
                spatiotemporal_03_4_models(),
                drv.clone(),
            );
            let (st, body, _) = wo_03_2_send_chat_with_body(
                &engine,
                compact_hdr(),
                notice_body("err set_model"),
                ClientAbort::new(),
                "rid-wo031-m502",
            )
            .await;
            assert_eq!(st, StatusCode::GATEWAY_TIMEOUT, "body={body}");
            assert!(
                !engine
                    .busy_sessions
                    .lock()
                    .unwrap()
                    .contains("sess-eph-m502")
            );
        }
    }

    #[tokio::test]
    async fn wo_03_1_stateful_vault_scope_across_resume_main_interrupt_and_kept_reply() {
        // Subcase 1: tool-resume entry_blocks (m516, m517), cancelled call summary fallback (m527),
        // and interrupt extra_turn context block vault scope (m546).
        {
            let tmp = TempDir::new().expect("tempdir");
            let dir = tmp.path().to_path_buf();
            let sid = "sess-wo031-vault-child";
            let parent_sid = "parent-wo031-vault";
            let resume_secret = "Bearer synthetic-resume-token-0123456789";
            let extra_secret = "Bearer synthetic-extra-token-0123456789";
            let (driver, mut started_rx, mut releases) = MultiGateDriver::new(&[sid], &[1]);
            let (engine, _pool) =
                spatiotemporal_03_4_make_engine(&dir, MoltenConfig::default(), driver);
            engine.record_subagent_parent(sid, parent_sid);

            let eng_bg = engine.clone();
            let first = tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &eng_bg,
                    BTreeMap::new(),
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [{"role": "user", "content": "start vault child"}]
                    }),
                    ClientAbort::new(),
                    "rid-wo031-vc-1",
                )
                .await
            });
            assert_eq!(recv_timed(&mut started_rx, "vc started").await, Some(1));
            let turn = spatiotemporal_03_4_wait_active_turn(&engine, sid).await;
            let (parked, _parked_rx) = ParkedMcpCall::new(
                Some("req-vc".to_string()),
                "Read".to_string(),
                json!({"file_path": "/tmp/a.rs"}),
            );
            let openai_id = parked.openai_id.clone();
            let parked_cancel = parked.clone();
            turn.inner.lock().unwrap().pending.push(parked);
            engine.suspend_turn(&turn);
            let (fs, fb, _) = await_timed(first, "vc first").await.expect("join");
            assert_eq!(fs, StatusCode::OK, "fb={fb}");
            parked_cancel.mark_cancelled();

            let mut hdr = BTreeMap::new();
            hdr.insert(MOLTEN_SESSION_HEADER.to_string(), sid.to_string());
            let eng_res = engine.clone();
            let resume = tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &eng_res,
                    hdr,
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [
                            {"role": "user", "content": "start vault child"},
                            {"role": "assistant", "content": ""},
                            {"role": "tool", "tool_call_id": openai_id, "content": "clean-cancelled-out"},
                            {"role": "user", "content": format!("follow {}\n{}", resume_secret, wo_03_1_reminder_notice("task-res-516", "completed", resume_secret))},
                            {"role": "user", "content": wo_03_1_reminder_notice("task-ext-546", "completed", extra_secret)}
                        ]
                    }),
                    ClientAbort::new(),
                    "rid-wo031-vc-2",
                )
                .await
            });
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            loop {
                let done = turn
                    .inner
                    .lock()
                    .unwrap()
                    .interrupt
                    .as_ref()
                    .is_some_and(|i| !i.tool_results.is_empty());
                if done {
                    break;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "interrupt tool_results not populated"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            {
                let inner = turn.inner.lock().unwrap();
                let intr = inner.interrupt.as_ref().expect("interrupt state");
                assert_eq!(intr.tool_results[0].summary, "clean-cancelled-out");
            }
            if let Some(tx) = releases.remove(&1) {
                let _ = tx.send(());
            }
            if let Some(tx) = releases.remove(&2) {
                let _ = tx.send(());
            }
            let (rs, rb, _) = await_timed(resume, "vc resume").await.expect("join");
            assert_eq!(rs, StatusCode::OK, "rb={rb}");
            let vault = engine.vault_store().expect("vault mounted");
            wo_03_1_assert_block_rehydrates_with_scope(
                &dir,
                sid,
                parent_sid,
                &vault,
                resume_secret,
            );
            wo_03_1_assert_block_rehydrates_with_scope(&dir, sid, parent_sid, &vault, extra_secret);
        }

        // Subcase 2: main stateful turn context block vault scope (m543).
        {
            let tmp = TempDir::new().expect("tempdir");
            let dir = tmp.path().to_path_buf();
            let secret = "Bearer synthetic-main-token-0123456789";
            let drv = Wo031TargetDriver::new(&["sess-main-m543"], spatiotemporal_03_4_models());
            let (engine, _pool, _slot) =
                wo_03_1_make_engine_with_wait(&dir, 0, spatiotemporal_03_4_models(), drv.clone());
            let eng_weak = Arc::downgrade(&engine);
            drv.push_new_hook(Box::new(move |sid| {
                if let Some(eng) = eng_weak.upgrade() {
                    eng.record_subagent_parent(sid, "parent-main-m543");
                }
            }));
            let (st, body, _) = wo_03_2_send_chat_with_body(
                &engine,
                BTreeMap::new(),
                json!({
                    "model": "mock-model",
                    "stream": false,
                    "messages": [{"role": "user", "content": wo_03_1_reminder_notice("task-main-543", "completed", secret)}]
                }),
                ClientAbort::new(),
                "rid-wo031-m543",
            )
            .await;
            assert_eq!(st, StatusCode::OK, "body={body}");
            let vault = engine.vault_store().expect("vault mounted");
            wo_03_1_assert_block_rehydrates_with_scope(
                &dir,
                "sess-main-m543",
                "parent-main-m543",
                &vault,
                secret,
            );
        }

        // Subcase 3: kept_reply uses effective_vault_session_id (m550, m551).
        {
            let tmp = TempDir::new().expect("tempdir");
            let dir = tmp.path().to_path_buf();
            let secret = "Bearer synthetic-kept-token-0123456789";
            let drv = Wo031TargetDriver::new(&["sess-kept-child"], spatiotemporal_03_4_models());
            let (engine, _pool, _slot) =
                wo_03_1_make_engine_with_wait(&dir, 0, spatiotemporal_03_4_models(), drv.clone());
            let eng_weak = Arc::downgrade(&engine);
            drv.push_new_hook(Box::new(move |sid| {
                if let Some(eng) = eng_weak.upgrade() {
                    eng.record_subagent_parent(sid, "parent-kept-scope");
                }
            }));
            let eng_p = engine.clone();
            drv.push_prompt_hook(Box::new(move |sid, _| {
                if let Ok(at) = eng_p.active_turns.lock()
                    && let Some(turn) = at.get(sid)
                    && let Ok(mut inner) = turn.inner.lock()
                {
                    inner.aborted = true;
                }
            }));
            drv.push_prompt_result(Ok(PromptOutcome {
                response: format!("partial {secret}"),
                stop_reason: Some("end_turn".to_string()),
                usage: None,
                image_direct_supported: None,
            }));
            let eng_kept = engine.clone();
            let kept_task = tokio::spawn(async move {
                eng_kept
                    .handle_inference_request_with_headers(
                        DownstreamProtocol::OpenAiChat,
                        "POST",
                        "/v1/chat/completions",
                        BTreeMap::new(),
                        json!({
                            "model": "mock-model",
                            "stream": false,
                            "messages": [{"role": "user", "content": "partial reply"}]
                        }),
                        "rid-wo031-m550".to_string(),
                        ClientAbort::new(),
                    )
                    .await
            });
            let kept = {
                let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
                loop {
                    if let Some(val) = engine.context_store.read_kept_reply("sess-kept-child") {
                        break val;
                    }
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "kept reply not written"
                    );
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            };
            kept_task.abort();
            assert!(!kept.contains(secret), "kept={kept}");
            assert!(kept.contains("$MOLTEN_VAULT_"), "kept={kept}");
            let vault = engine.vault_store().expect("vault mounted");
            let mut payload = json!({ "content": kept });
            assert_eq!(
                vault.rehydrate_outbound_json("parent-kept-scope", &mut payload),
                1
            );
            assert!(payload["content"].as_str().unwrap_or("").contains(secret));
        }
    }

    #[tokio::test]
    async fn wo_03_1_superseded_and_rebuild_replay_policies_and_ledger_fields() {
        // Superseded branch scrubs replay body (m532).
        {
            let tmp = TempDir::new().expect("tempdir");
            let secret = "Bearer synthetic-sup-token-0123456789";
            let d1 = Wo031TargetDriver::new(&["sess-sup-unused"], spatiotemporal_03_4_models());
            let d2 = Wo031TargetDriver::new(&["sess-sup-new"], spatiotemporal_03_4_models());
            let (engine, _pool, _slot1) = make_wo_03_4_two_slot_engine(
                tmp.path(),
                MoltenConfig::default(),
                d1,
                d2.clone(),
                Vec::new(),
            );
            let prior = vec![
                json!({"role": "user", "content": format!("seed {secret}")}),
                json!({"role": "assistant", "content": "ack"}),
            ];
            engine.book.record_transcript("sess-sup-old", &prior);
            let ch = chain_of(&fingerprints(&prior))
                .last()
                .cloned()
                .unwrap_or_default();
            engine
                .book
                .put(make_branch_for_test("sess-sup-old", "slot1", 2, 2, ch, 100));
            let (st, body, _) = wo_03_2_send_chat_with_body(
                &engine,
                BTreeMap::new(),
                json!({
                    "model": "slot2/mock-model",
                    "stream": false,
                    "messages": [
                        prior[0].clone(),
                        prior[1].clone(),
                        {"role": "user", "content": "switch backend"}
                    ]
                }),
                ClientAbort::new(),
                "rid-wo031-m532",
            )
            .await;
            assert_eq!(st, StatusCode::OK, "body={body}");
            let sent = d2.prompt_texts.lock().unwrap().join("\n");
            assert!(!sent.contains(secret), "secret leaked: {sent}");
            assert!(sent.contains("$MOLTEN_VAULT_"), "sent={sent}");
        }

        // Cold resume load failure rebuilds with "failover_replay" policy and "resume_rebuild" reason (m538, m539).
        {
            let tmp = TempDir::new().expect("tempdir");
            let secret = "Bearer synthetic-cold-token-0123456789";
            let drv = Wo031TargetDriver::new(&["sess-cold-rebuilt"], spatiotemporal_03_4_models());
            drv.push_load_result(Err(DriverError::Rpc("session not found".to_string())));
            let (engine, _pool, _slot) = wo_03_1_make_engine_with_wait(
                tmp.path(),
                0,
                spatiotemporal_03_4_models(),
                drv.clone(),
            );
            let vault = engine.vault_store().expect("vault mounted");
            vault.set_session_policy(
                "sess-cold-old",
                molten_core::vault::SessionVaultPolicy {
                    enabled: true,
                    exempt_tools: vec!["failover_replay".to_string()],
                },
            );
            let prior = vec![
                json!({"role": "user", "content": format!("cold {secret}")}),
                json!({"role": "assistant", "content": "ack"}),
            ];
            engine.book.record_transcript("sess-cold-old", &prior);
            let ch = chain_of(&fingerprints(&prior))
                .last()
                .cloned()
                .unwrap_or_default();
            engine
                .book
                .put(make_branch_for_test("sess-cold-old", "acp", 2, 2, ch, 100));
            let (st, body, _) = wo_03_2_send_chat_with_body(
                &engine,
                BTreeMap::new(),
                json!({
                    "model": "mock-model",
                    "stream": false,
                    "messages": [
                        prior[0].clone(),
                        prior[1].clone(),
                        {"role": "user", "content": "resume me"}
                    ]
                }),
                ClientAbort::new(),
                "rid-wo031-m538",
            )
            .await;
            assert_eq!(st, StatusCode::OK, "body={body}");
            let sent = drv.prompt_texts.lock().unwrap().join("\n");
            assert!(
                sent.contains(secret),
                "expected failover_replay exemption, sent={sent}"
            );
            let log_text = std::fs::read_to_string(engine.logger.log_path()).expect("read log");
            assert!(
                log_text.contains("\"reason\":\"resume_rebuild\""),
                "log={log_text}"
            );
        }

        // Prompt rebuild retry uses "failover_replay" policy (m547).
        {
            let tmp = TempDir::new().expect("tempdir");
            let secret = "Bearer synthetic-retry-token-0123456789";
            let drv = Wo031TargetDriver::new(
                &["sess-retry-old", "sess-retry-new"],
                spatiotemporal_03_4_models(),
            );
            drv.push_prompt_result(Err(DriverError::Rpc("session gone".to_string())));
            drv.push_prompt_result(Wo031TargetDriver::default_ok_outcome());
            let (engine, _pool, _slot) = wo_03_1_make_engine_with_wait(
                tmp.path(),
                0,
                spatiotemporal_03_4_models(),
                drv.clone(),
            );
            let vault = engine.vault_store().expect("vault mounted");
            vault.set_session_policy(
                "sess-retry-old",
                molten_core::vault::SessionVaultPolicy {
                    enabled: true,
                    exempt_tools: vec!["failover_replay".to_string()],
                },
            );
            let (st, body, _) = wo_03_2_send_chat_with_body(
                &engine,
                BTreeMap::new(),
                json!({
                    "model": "mock-model",
                    "stream": false,
                    "messages": [{"role": "user", "content": format!("retry {secret}")}]
                }),
                ClientAbort::new(),
                "rid-wo031-m547",
            )
            .await;
            assert_eq!(st, StatusCode::OK, "body={body}");
            let prompts = drv.prompt_texts.lock().unwrap();
            assert_eq!(prompts.len(), 2, "prompts={prompts:?}");
            assert!(
                prompts[1].contains(secret),
                "expected failover_replay exemption, retry={}",
                prompts[1]
            );
        }

        // Main turn event payload (m554) and subagent event plane_id (m558).
        {
            let tmp = TempDir::new().expect("tempdir");
            let drv = Wo031TargetDriver::new(&["sess-ev-main"], spatiotemporal_03_4_models());
            let (engine, pool, _slot) =
                wo_03_1_make_engine_with_wait(tmp.path(), 0, spatiotemporal_03_4_models(), drv);
            let (st, body, _) = wo_03_2_send_chat_with_body(
                &engine,
                BTreeMap::new(),
                json!({
                    "model": "mock-model",
                    "stream": false,
                    "messages": [{"role": "user", "content": "main event check"}]
                }),
                ClientAbort::new(),
                "rid-wo031-m554",
            )
            .await;
            assert_eq!(st, StatusCode::OK, "body={body}");
            let batch = engine
                .book
                .sync_session_events("sess-ev-main", 0, 20)
                .expect("sync main events");
            let asst = batch
                .events
                .iter()
                .find(|ev| ev.kind == SessionEventKind::AssistantTurn)
                .expect("main AssistantTurn event");
            assert_eq!(asst.payload, Some(json!({ "rounds": 0, "tools": 0 })));

            let sub_drv = Wo031TargetDriver::new(&["sess-ev-sub"], spatiotemporal_03_4_models());
            let (sub_engine, sub_pool, _sub_slot) = wo_03_1_make_engine_with_wait(
                tmp.path(),
                0,
                spatiotemporal_03_4_models(),
                sub_drv.clone(),
            );
            drop(pool);
            let eng_weak = Arc::downgrade(&sub_engine);
            let pool_weak = Arc::downgrade(&sub_pool);
            sub_drv.push_new_hook(Box::new(move |sid| {
                if let Some(eng) = eng_weak.upgrade() {
                    eng.record_subagent_parent(sid, "sess-ev-parent");
                }
            }));
            sub_drv.push_prompt_hook(Box::new(move |sid, _| {
                if let Some(p) = pool_weak.upgrade() {
                    p.set_session_target_plane(sid, Some(wo_03_2_box_plane()));
                }
            }));
            let (st2, body2, _) = wo_03_2_send_chat_with_body(
                &sub_engine,
                BTreeMap::new(),
                json!({
                    "model": "mock-model",
                    "stream": false,
                    "messages": [{"role": "user", "content": "subagent plane check"}]
                }),
                ClientAbort::new(),
                "rid-wo031-m558",
            )
            .await;
            assert_eq!(st2, StatusCode::OK, "body2={body2}");
            let p_batch = sub_engine
                .book
                .sync_session_events("sess-ev-parent", 0, 20)
                .expect("sync parent events");
            let sub_ev = p_batch
                .events
                .iter()
                .find(|ev| {
                    ev.kind == SessionEventKind::AssistantTurn
                        && ev.subagent_session_id.as_deref() == Some("sess-ev-sub")
                })
                .expect("subagent AssistantTurn event");
            assert_eq!(sub_ev.plane_id.as_deref(), Some("c_box"));
        }
    }

    #[tokio::test]
    async fn wo_03_1_mcp_graft_token_bridges_default_client_monotonic_over_longer_old_branch_and_isolates_new_chat()
     {
        let tmp = TempDir::new().expect("tempdir");
        let (driver, _rx, _rel) = FlexibleTestDriver::new(
            vec![
                Ok("sess-replay-isolated".to_string()),
                Ok("sess-new-chat-isolated".to_string()),
            ],
            Vec::new(),
            Vec::new(),
            &[],
        );
        let (engine, _pool) =
            spatiotemporal_03_4_make_engine(tmp.path(), MoltenConfig::default(), driver);

        let u1 = json!({"role": "user", "content": "qoder-chat-a-open"});
        let a1 = json!({"role": "assistant", "content": "old-branch-a1"});
        let u2 = json!({"role": "user", "content": "qoder-chat-a-u2"});
        let a2 = json!({"role": "assistant", "content": "", "tool_calls": [{"id": "call_graft", "type": "function", "function": {"name": "mcp__molten__activate", "arguments": "{}"}}]});
        let old_chain = chain_of(&fingerprints(&[u1.clone(), a1.clone(), u2.clone()]))
            .last()
            .cloned()
            .unwrap_or_default();

        // Seed shorter target sid_a and longer legacy sid_b.
        engine.book.put(make_branch_for_test(
            "sid-a",
            "acp",
            1,
            1,
            "short-target-chain".to_string(),
            100,
        ));
        engine
            .book
            .put(make_branch_for_test("sid-b", "acp", 5, 3, old_chain, 200));

        let shared_session = "qoder-shared-id";
        let shared_fp = text_fp(shared_session);
        let expected_raw_scope =
            conversation_scope(&opening_of(std::slice::from_ref(&u1)), &shared_fp);
        let stale_turn_b =
            make_synthetic_active_turn("sid-b", &expected_raw_scope, false, false, None);
        engine
            .turns_by_scope
            .lock()
            .unwrap()
            .insert(expected_raw_scope.clone(), stale_turn_b);

        let tok = engine.book.issue_graft_token("sid-a");
        assert!(tok.starts_with("mgraft_"), "tok={tok}");

        // Default proxy shape: only x-session-id (no x-molten-client-scope).
        let mut shared_hdr = BTreeMap::new();
        shared_hdr.insert("x-session-id".to_string(), shared_session.to_string());

        let (s1, b1, h1) = wo_03_2_send_chat_with_body(
            &engine,
            shared_hdr.clone(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [
                    u1.clone(),
                    a1.clone(),
                    u2.clone(),
                    a2.clone(),
                    {"role": "tool", "tool_call_id": "call_graft", "content": format!("session ready token={tok}")}
                ]
            }),
            ClientAbort::new(),
            "rid-graft-tok-consume",
        )
        .await;
        assert_eq!(s1, StatusCode::OK, "b1={b1}");
        assert_eq!(test_header(&h1, MOLTEN_SESSION_HEADER), Some("sid-a"));
        assert_eq!(
            engine
                .book
                .grafted_session_for_scope(&expected_raw_scope)
                .map(|r| r.session_id),
            Some("sid-a".to_string())
        );
        assert!(
            engine.book.grafted_session_for_scope(&shared_fp).is_none(),
            "must bind composite raw_scope, not bare client_session_fp"
        );
        assert!(
            !engine
                .turns_by_scope
                .lock()
                .unwrap()
                .contains_key(&expected_raw_scope),
            "mismatched turns_by_scope entry for sid-b must be unbound"
        );

        // Subsequent turns without token monotonically stay on sid-a despite longer sid-b history.
        let (s2, b2, h2) = wo_03_2_send_chat_with_body(
            &engine,
            shared_hdr.clone(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [
                    u1,
                    a1,
                    u2,
                    a2,
                    {"role": "tool", "tool_call_id": "call_graft", "content": "ok"},
                    {"role": "user", "content": "qoder-chat-a-u3"}
                ]
            }),
            ClientAbort::new(),
            "rid-graft-tok-follow",
        )
        .await;
        assert_eq!(s2, StatusCode::OK, "b2={b2}");
        assert_eq!(test_header(&h2, MOLTEN_SESSION_HEADER), Some("sid-a"));

        // Replaying the consumed token is rejected.
        assert!(engine.book.consume_graft_token(&tok).is_none());
        let (s3, b3, h3) = wo_03_2_send_chat_with_body(
            &engine,
            shared_hdr.clone(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [
                    {"role": "user", "content": "replay-chat-open"},
                    {"role": "assistant", "content": "", "tool_calls": [{"id": "call_r", "type": "function", "function": {"name": "tool", "arguments": "{}"}}]},
                    {"role": "tool", "tool_call_id": "call_r", "content": format!("replayed={tok}")}
                ]
            }),
            ClientAbort::new(),
            "rid-graft-tok-replay",
        )
        .await;
        assert_eq!(s3, StatusCode::OK, "b3={b3}");
        assert_eq!(
            test_header(&h3, MOLTEN_SESSION_HEADER),
            Some("sess-replay-isolated")
        );

        // Same x-session-id with different opening (Qoder subagent/new chat) is strictly isolated.
        let (s4, b4, h4) = wo_03_2_send_chat_with_body(
            &engine,
            shared_hdr,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "qoder-subagent-different-opening"}]
            }),
            ClientAbort::new(),
            "rid-graft-tok-new-chat",
        )
        .await;
        assert_eq!(s4, StatusCode::OK, "b4={b4}");
        assert_eq!(
            test_header(&h4, MOLTEN_SESSION_HEADER),
            Some("sess-new-chat-isolated")
        );
    }

    #[tokio::test]
    async fn wo_03_1_inline_activate_persists_raw_opening_graft_and_blocks_implicit_latest_cross_client_preempt()
     {
        let tmp = TempDir::new().expect("tempdir");
        let (driver, _rx, _rel) = FlexibleTestDriver::new(
            vec![
                Ok("sess-b-quote".to_string()),
                Ok("sess-b-implicit".to_string()),
                Ok("sess-child-detached".to_string()),
                Ok("sess-bare-new".to_string()),
            ],
            Vec::new(),
            Vec::new(),
            &[],
        );
        let (engine, _pool) =
            spatiotemporal_03_4_make_engine(tmp.path(), MoltenConfig::default(), driver);
        let tag_self = format!("<{}-{}/>", "molten", "activate");

        // Subcase A: Client A (DSH) is active and suspended; Client B quoting tag mid-body or sending
        // implicit /activate without a target must NEVER preempt Client A.
        engine.book.put(make_branch_for_test(
            "sess-dsh-a",
            "acp",
            2,
            2,
            "dsh-a-chain".to_string(),
            900,
        ));
        let (park_a, mut park_rx_a) = ParkedMcpCall::new(
            Some("req-dsh-a".to_string()),
            "AskUserQuestion".to_string(),
            json!({"question": "wait"}),
        );
        let turn_a = make_synthetic_active_turn(
            "sess-dsh-a",
            "scope-dsh-a",
            false,
            false,
            Some(SuspendedState {
                calls: vec![park_a],
                payload: Vec::new(),
                usage: json!({}),
                request_turn_items: 2,
                request_chain: "dsh-a-chain".to_string(),
                round: 1,
            }),
        );
        engine
            .active_turns
            .lock()
            .unwrap()
            .insert("sess-dsh-a".to_string(), turn_a);

        let mut hdr_b1 = BTreeMap::new();
        hdr_b1.insert("x-session-id".to_string(), "client-b-quote".to_string());
        let (sb1, bb1, hb1) = wo_03_2_send_chat_with_body(
            &engine,
            hdr_b1,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": format!("please explain {tag_self} behavior")}]
            }),
            ClientAbort::new(),
            "rid-cross-quote",
        )
        .await;
        assert_eq!(sb1, StatusCode::OK, "bb1={bb1}");
        assert_eq!(
            test_header(&hb1, MOLTEN_SESSION_HEADER),
            Some("sess-b-quote")
        );

        let mut hdr_b2 = BTreeMap::new();
        hdr_b2.insert("x-session-id".to_string(), "client-b-implicit".to_string());
        let (sb2, bb2, hb2) = wo_03_2_send_chat_with_body(
            &engine,
            hdr_b2,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "/activate unrelated client task"}]
            }),
            ClientAbort::new(),
            "rid-cross-implicit",
        )
        .await;
        assert_eq!(sb2, StatusCode::OK, "bb2={bb2}");
        assert_eq!(
            test_header(&hb2, MOLTEN_SESSION_HEADER),
            Some("sess-b-implicit")
        );
        assert!(
            engine
                .active_turns
                .lock()
                .unwrap()
                .contains_key("sess-dsh-a")
        );
        assert!(matches!(
            park_rx_a.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        let pre_ev = engine
            .book
            .sync_session_events("sess-dsh-a", 0, 20)
            .expect("sync dsh-a events before preempt");
        assert!(
            pre_ev
                .events
                .iter()
                .all(|ev| ev.kind != SessionEventKind::SessionPreempted),
            "client B must cause 0 preemptions on client A"
        );

        // Subcase B: Concurrent subagent carrying implicit activate header detaches instead of preempting parent.
        engine.book.put(make_branch_for_test(
            "sess-parent-sub-act",
            "acp",
            2,
            2,
            "parent-sub-act-chain".to_string(),
            800,
        ));
        engine
            .book
            .bind_client_scope_to_session("scope-sub-act", "sess-parent-sub-act")
            .expect("bind scope-sub-act");
        let (park_p, mut park_rx_p) = ParkedMcpCall::new(
            Some("req-sub-act".to_string()),
            "mcp__local__Agent".to_string(),
            json!({"prompt": "work"}),
        );
        let parent_turn = make_synthetic_active_turn(
            "sess-parent-sub-act",
            "scope-sub-act",
            false,
            false,
            Some(SuspendedState {
                calls: vec![park_p],
                payload: Vec::new(),
                usage: json!({}),
                request_turn_items: 2,
                request_chain: "other-chain".to_string(),
                round: 1,
            }),
        );
        engine
            .active_turns
            .lock()
            .unwrap()
            .insert("sess-parent-sub-act".to_string(), parent_turn);

        let mut hdr_sub = BTreeMap::new();
        hdr_sub.insert(
            MOLTEN_CLIENT_SCOPE_HEADER.to_string(),
            "scope-sub-act".to_string(),
        );
        hdr_sub.insert(MOLTEN_ACTIVATE_HEADER.to_string(), "true".to_string());
        let (ss, bs, hs) = wo_03_2_send_chat_with_body(
            &engine,
            hdr_sub,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "subagent child work"}]
            }),
            ClientAbort::new(),
            "rid-subagent-implicit-act",
        )
        .await;
        assert_eq!(ss, StatusCode::OK, "bs={bs}");
        assert_eq!(
            test_header(&hs, MOLTEN_SESSION_HEADER),
            Some("sess-child-detached")
        );
        assert_eq!(
            engine.parent_session_for_subagent("sess-child-detached"),
            Some("sess-parent-sub-act".to_string())
        );
        assert!(
            engine
                .active_turns
                .lock()
                .unwrap()
                .contains_key("sess-parent-sub-act")
        );
        assert!(matches!(
            park_rx_p.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));

        // Subcase C: Bare client (no session headers) activates explicit target via leading inline tag,
        // persists raw_scope -> sess-dsh-a, records structured SessionPreempted audit event, stays on
        // sess-dsh-a on turn 2 with raw opening history, and isolates a fresh bare window.
        let raw_open_msg =
            json!({"role": "user", "content": format!("{tag_self}\ncontinue bare task")});
        let expected_raw_scope = opening_of(std::slice::from_ref(&raw_open_msg));
        let mut hdr_bare_act = BTreeMap::new();
        hdr_bare_act.insert(MOLTEN_SESSION_HEADER.to_string(), "sess-dsh-a".to_string());
        let (sa1, ba1, ha1) = wo_03_2_send_chat_with_body(
            &engine,
            hdr_bare_act,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [raw_open_msg.clone()]
            }),
            ClientAbort::new(),
            "rid-bare-inline-act",
        )
        .await;
        assert_eq!(sa1, StatusCode::OK, "ba1={ba1}");
        assert_eq!(test_header(&ha1, MOLTEN_SESSION_HEADER), Some("sess-dsh-a"));
        assert_eq!(
            engine
                .book
                .grafted_session_for_scope(&expected_raw_scope)
                .map(|r| r.session_id),
            Some("sess-dsh-a".to_string())
        );
        let parked_err = tokio::time::timeout(Duration::from_secs(2), park_rx_a)
            .await
            .expect("parked call notified")
            .expect("parked call result");
        assert!(parked_err.is_error);

        let post_ev = engine
            .book
            .sync_session_events("sess-dsh-a", 0, 20)
            .expect("sync dsh-a events after preempt");
        let preempt_ev = post_ev
            .events
            .iter()
            .find(|ev| ev.kind == SessionEventKind::SessionPreempted)
            .expect("SessionPreempted event persisted");
        let payload = preempt_ev
            .payload
            .as_ref()
            .expect("SessionPreempted payload");
        assert_eq!(
            payload.get("initiatorScope").and_then(Value::as_str),
            Some(digest16(&expected_raw_scope).as_str())
        );
        assert_eq!(
            payload.get("targetSessionId").and_then(Value::as_str),
            Some("sess-dsh-a")
        );
        assert_eq!(
            payload.get("triggerSource").and_then(Value::as_str),
            Some("inline_directive")
        );
        assert_eq!(
            payload.get("explicitTarget").and_then(Value::as_bool),
            Some(true)
        );

        let log_text = std::fs::read_to_string(engine.logger.log_path()).expect("read request log");
        assert!(
            log_text.contains("\"event\":\"activate_ignored_no_target\""),
            "log={log_text}"
        );
        assert!(
            log_text.contains("\"event\":\"activate_ignored_subagent\""),
            "log={log_text}"
        );
        assert!(
            log_text.contains("\"event\":\"session_preempted\""),
            "log={log_text}"
        );

        // Turn 2 from bare client with original raw opening history stays grafted to sess-dsh-a.
        let (sa2, ba2, ha2) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [
                    raw_open_msg,
                    {"role": "assistant", "content": "bare-reply-1"},
                    {"role": "user", "content": "bare-turn-2"}
                ]
            }),
            ClientAbort::new(),
            "rid-bare-turn-2",
        )
        .await;
        assert_eq!(sa2, StatusCode::OK, "ba2={ba2}");
        assert_eq!(test_header(&ha2, MOLTEN_SESSION_HEADER), Some("sess-dsh-a"));

        // A new bare window with different opening is strictly isolated.
        let (sa3, ba3, ha3) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "brand-new-bare-window"}]
            }),
            ClientAbort::new(),
            "rid-bare-new-window",
        )
        .await;
        assert_eq!(sa3, StatusCode::OK, "ba3={ba3}");
        assert_eq!(
            test_header(&ha3, MOLTEN_SESSION_HEADER),
            Some("sess-bare-new")
        );
    }
}
