use std::collections::{HashMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use molten_core::config::{CapabilitySnapshot, ClaudeDriverConfig, MoltenConfig, UpstreamKind};
use molten_core::history::PromptBlock;
use molten_core::store::{StateDb, ensure_dir_0700, state_db_path, write_json_atomic};
use molten_core::translate::{ModelEntry, UpstreamUsage};
use serde_json::{Map, Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use uuid::Uuid;

use crate::acp::NON_INTERACTIVE_ENV;
use crate::proc_group::{configure_process_group, terminate_process_group};
use crate::{
    DriverError, OpenedSession, PromptOutcome, ReasoningDriver, SessionOpenOptions, UpdateCallback,
};

#[derive(Debug, Clone)]
struct ClaudeSessionState {
    model_id: String,
    session_started: bool,
    mcp_config_path: Option<PathBuf>,
}

#[derive(Default)]
struct CancelState {
    /// `Some(pid)` while a spawned child is active; `None` during pre-spawn setup.
    active_turns: HashMap<String, Option<u32>>,
    /// Unconsumed cancel requests for `session_id`.
    cancelled: HashSet<String>,
}

fn cancelled_outcome() -> PromptOutcome {
    PromptOutcome {
        response: String::new(),
        stop_reason: Some("cancelled".to_string()),
        usage: None,
        image_direct_supported: None,
    }
}

const QODER_APP_ELECTRON_BIN: &str = "/Applications/Qoder.app/Contents/MacOS/Qoder";
const QODER_APP_WORKER_JS: &str =
    "/Applications/Qoder.app/Contents/Resources/app/resources/bin/worker/dist/main.js";
const CLAUDE_SCOPE_KEY: &str = "claude";
const QODER_SCOPE_KEY: &str = "qoder";

fn known_sessions_scope_key(is_qoder: bool, slot_id: Option<&str>) -> String {
    let cli_tag = if is_qoder {
        QODER_SCOPE_KEY
    } else {
        CLAUDE_SCOPE_KEY
    };
    let trimmed_slot = slot_id.map(str::trim).filter(|s| !s.is_empty());
    match trimmed_slot {
        Some(slot) => format!("{cli_tag}::{slot}"),
        None => cli_tag.to_string(),
    }
}

fn is_missing_session_error(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("no conversation found")
        || lower.contains("no session found")
        || lower.contains("no such session")
        || lower.contains("no such conversation")
        || lower.contains("unknown session")
        || ((lower.contains("session") || lower.contains("conversation"))
            && (lower.contains("not found") || lower.contains("does not exist")))
}

pub fn resolve_qoder_reasoning_binary(configured_bin: &str) -> (String, Vec<String>, bool) {
    let trimmed = configured_bin.trim();
    if trimmed != "qoder" && trimmed != "qodercli" {
        return (configured_bin.to_string(), Vec::new(), false);
    }
    let env_electron = std::env::var_os("MOLTEN_QODER_ELECTRON_BIN");
    let env_worker = std::env::var_os("MOLTEN_QODER_WORKER_JS");
    resolve_qoder_reasoning_binary_with(
        trimmed,
        env_electron.as_deref(),
        env_worker.as_deref(),
        QODER_APP_ELECTRON_BIN,
        QODER_APP_WORKER_JS,
    )
}

fn resolve_qoder_reasoning_binary_with(
    fallback_bin: &str,
    env_electron: Option<&OsStr>,
    env_worker: Option<&OsStr>,
    app_electron: &str,
    app_worker: &str,
) -> (String, Vec<String>, bool) {
    if let (Some(electron), Some(worker)) = (env_electron, env_worker) {
        let electron_path = Path::new(electron);
        let worker_path = Path::new(worker);
        if electron_path.is_file() && worker_path.is_file() {
            return (
                electron_path.to_string_lossy().into_owned(),
                vec![worker_path.to_string_lossy().into_owned()],
                true,
            );
        }
    }
    let electron_path = Path::new(app_electron);
    let worker_path = Path::new(app_worker);
    if electron_path.is_file() && worker_path.is_file() {
        return (app_electron.to_string(), vec![app_worker.to_string()], true);
    }
    (fallback_bin.to_string(), Vec::new(), false)
}

fn is_nested_qoder_env_key(name: &str) -> bool {
    if name.starts_with("MOLTEN_QODER_") {
        return false;
    }
    name.starts_with("QODER") || name.starts_with("__QODER")
}

fn scrub_nested_qoder_env(cmd: &mut Command) {
    for (key, _) in std::env::vars_os() {
        let name = key.to_string_lossy();
        if is_nested_qoder_env_key(&name) {
            cmd.env_remove(&key);
        }
    }
}

pub struct ClaudeCodeHarnessDriver {
    cfg: ClaudeDriverConfig,
    is_qoder: bool,
    state_dir: PathBuf,
    known_sessions_scope_key: String,
    cwd: PathBuf,
    extra_env: HashMap<String, String>,
    capabilities: Mutex<CapabilitySnapshot>,
    sessions: Mutex<HashMap<String, ClaudeSessionState>>,
    cancel_state: Mutex<CancelState>,
}

impl ClaudeCodeHarnessDriver {
    pub fn new(
        molten_cfg: &MoltenConfig,
        claude_cfg: &ClaudeDriverConfig,
        state_dir: PathBuf,
        cwd: PathBuf,
        extra_env: HashMap<String, String>,
    ) -> Arc<Self> {
        Self::new_for_slot(molten_cfg, claude_cfg, state_dir, cwd, extra_env, None)
    }

    pub fn new_for_slot(
        molten_cfg: &MoltenConfig,
        claude_cfg: &ClaudeDriverConfig,
        state_dir: PathBuf,
        cwd: PathBuf,
        extra_env: HashMap<String, String>,
        slot_id: Option<&str>,
    ) -> Arc<Self> {
        let is_qoder = claude_cfg.is_qoder_profile(&molten_cfg.upstream);
        Self::build(
            molten_cfg, claude_cfg, state_dir, cwd, extra_env, is_qoder, slot_id,
        )
    }

    pub fn with_qoder(
        molten_cfg: &MoltenConfig,
        qoder_cfg: &ClaudeDriverConfig,
        state_dir: PathBuf,
        cwd: PathBuf,
        extra_env: HashMap<String, String>,
    ) -> Arc<Self> {
        Self::with_qoder_for_slot(molten_cfg, qoder_cfg, state_dir, cwd, extra_env, None)
    }

    pub fn with_qoder_for_slot(
        molten_cfg: &MoltenConfig,
        qoder_cfg: &ClaudeDriverConfig,
        state_dir: PathBuf,
        cwd: PathBuf,
        extra_env: HashMap<String, String>,
        slot_id: Option<&str>,
    ) -> Arc<Self> {
        Self::build(
            molten_cfg, qoder_cfg, state_dir, cwd, extra_env, true, slot_id,
        )
    }

    fn build(
        molten_cfg: &MoltenConfig,
        cfg: &ClaudeDriverConfig,
        state_dir: PathBuf,
        cwd: PathBuf,
        extra_env: HashMap<String, String>,
        is_qoder: bool,
        slot_id: Option<&str>,
    ) -> Arc<Self> {
        let known_sessions_scope_key = known_sessions_scope_key(is_qoder, slot_id);
        Arc::new(Self {
            cfg: cfg.clone(),
            is_qoder,
            state_dir,
            known_sessions_scope_key,
            cwd,
            extra_env,
            capabilities: Mutex::new(molten_cfg.default_capabilities()),
            sessions: Mutex::new(HashMap::new()),
            cancel_state: Mutex::new(CancelState::default()),
        })
    }

    pub fn is_qoder(&self) -> bool {
        self.is_qoder
    }

    fn state_db_exists(&self) -> Result<bool, DriverError> {
        let db_path = state_db_path(&self.state_dir);
        match fs::symlink_metadata(&db_path) {
            Ok(_) => Ok(true),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
            Err(e) => Err(DriverError::Rpc(format!(
                "failed to inspect state db for known claude sessions: {e}"
            ))),
        }
    }

    fn is_known_session(&self, session_id: &str) -> Result<bool, DriverError> {
        if session_id.trim().is_empty() || !self.state_db_exists()? {
            return Ok(false);
        }
        let db = StateDb::open(&self.state_dir).map_err(|e| {
            DriverError::Rpc(format!(
                "failed to open state db for known claude sessions: {e}"
            ))
        })?;
        db.has_driver_known_session(&self.known_sessions_scope_key, session_id)
            .map_err(|e| {
                DriverError::Rpc(format!(
                    "failed to query known claude session {session_id}: {e}"
                ))
            })
    }

    fn record_known_session(&self, session_id: &str) -> Result<(), DriverError> {
        if session_id.trim().is_empty() {
            return Ok(());
        }
        let db = StateDb::open(&self.state_dir).map_err(|e| {
            DriverError::Rpc(format!(
                "failed to open state db to persist known claude session {session_id}: {e}"
            ))
        })?;
        db.insert_driver_known_session(&self.known_sessions_scope_key, session_id)
            .map_err(|e| {
                DriverError::Rpc(format!(
                    "failed to persist known claude session {session_id}: {e}"
                ))
            })
    }

    fn forget_known_session(&self, session_id: &str) -> Result<(), DriverError> {
        if session_id.trim().is_empty() || !self.state_db_exists()? {
            return Ok(());
        }
        let db = StateDb::open(&self.state_dir).map_err(|e| {
            DriverError::Rpc(format!(
                "failed to open state db to evict known claude session {session_id}: {e}"
            ))
        })?;
        db.remove_driver_known_session(&self.known_sessions_scope_key, session_id)
            .map_err(|e| {
                DriverError::Rpc(format!(
                    "failed to evict known claude session {session_id}: {e}"
                ))
            })
    }

    fn prompt_command_spec(
        &self,
        sess: &ClaudeSessionState,
        session_id: &str,
    ) -> (String, Vec<OsString>, bool) {
        let mut args: Vec<OsString> = Vec::new();
        let (program, use_electron_node) = if self.is_qoder {
            let (program, prefix_args, use_electron_node) =
                resolve_qoder_reasoning_binary(&self.cfg.bin);
            args.extend(prefix_args.into_iter().map(OsString::from));
            args.extend(
                [
                    "-p",
                    "--output-format",
                    "stream-json",
                    "--setting-sources",
                    "user",
                ]
                .into_iter()
                .map(OsString::from),
            );
            if !self.cfg.permission_mode.is_empty() {
                args.push("--permission-mode".into());
                args.push(self.cfg.permission_mode.clone().into());
            }
            if self.cfg.disable_native_tools {
                args.extend(
                    [
                        "--tools",
                        "",
                        "--disallowed-tools",
                        "WebSearch,WebFetch,ImageSearch",
                    ]
                    .into_iter()
                    .map(OsString::from),
                );
            }
            (program, use_electron_node)
        } else {
            args.extend(
                [
                    "-p",
                    "--output-format",
                    "stream-json",
                    "--verbose",
                    "--include-partial-messages",
                ]
                .into_iter()
                .map(OsString::from),
            );
            if !self.cfg.permission_mode.is_empty() {
                args.push("--permission-mode".into());
                args.push(self.cfg.permission_mode.clone().into());
            }
            if self.cfg.disable_native_tools {
                args.push("--tools".into());
                args.push("".into());
            }
            (self.cfg.bin.clone(), false)
        };
        if let Some(mcp_path) = &sess.mcp_config_path {
            if self.cfg.strict_mcp {
                args.push("--strict-mcp-config".into());
            }
            args.push("--mcp-config".into());
            args.push(mcp_path.as_os_str().to_os_string());
        }
        if !sess.model_id.is_empty() {
            args.push("--model".into());
            args.push(sess.model_id.clone().into());
        }
        if sess.session_started {
            args.push("--resume".into());
        } else {
            args.push("--session-id".into());
        }
        args.push(session_id.into());
        args.extend(self.cfg.args.iter().cloned().map(OsString::from));
        (program, args, use_electron_node)
    }

    fn write_session_mcp_config(
        &self,
        session_id: &str,
        mcp_servers: &[Value],
    ) -> Result<Option<PathBuf>, DriverError> {
        if mcp_servers.is_empty() {
            return Ok(None);
        }
        let mcp_dir = self.state_dir.join("claude-mcp");
        ensure_dir_0700(&mcp_dir).map_err(|e| DriverError::Rpc(e.to_string()))?;
        let mut servers_obj = Map::new();
        for srv in mcp_servers {
            let Some(name) = srv.get("name").and_then(Value::as_str) else {
                continue;
            };
            let Some(command) = srv.get("command").and_then(Value::as_str) else {
                continue;
            };
            let mut args: Vec<String> = srv
                .get("args")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .map(ToOwned::to_owned)
                        .collect()
                })
                .unwrap_or_default();
            if !args.iter().any(|a| a == "--session-id") {
                args.push("--session-id".to_string());
                args.push(session_id.to_string());
            }
            servers_obj.insert(
                name.to_string(),
                json!({
                    "type": "stdio",
                    "command": command,
                    "args": args,
                }),
            );
        }
        if servers_obj.is_empty() {
            return Ok(None);
        }
        let path = mcp_dir.join(format!("mcp-{session_id}.json"));
        write_json_atomic(&path, &json!({ "mcpServers": Value::Object(servers_obj) }))
            .map_err(|e| DriverError::Rpc(e.to_string()))?;
        Ok(Some(path))
    }

    fn default_models(&self) -> Vec<ModelEntry> {
        self.cfg
            .models
            .iter()
            .map(|id| ModelEntry {
                id: id.clone(),
                name: id.clone(),
            })
            .collect()
    }
}

#[async_trait]
impl ReasoningDriver for Arc<ClaudeCodeHarnessDriver> {
    fn kind(&self) -> UpstreamKind {
        UpstreamKind::ClaudeCode
    }

    fn display_name(&self) -> &'static str {
        "claude-code"
    }

    fn capabilities(&self) -> CapabilitySnapshot {
        self.capabilities.lock().expect("caps mutex").clone()
    }

    fn set_capabilities(&self, snapshot: CapabilitySnapshot) {
        if let Ok(mut g) = self.capabilities.lock() {
            *g = snapshot;
        }
    }

    async fn list_models(&self) -> Result<Vec<ModelEntry>, DriverError> {
        Ok(self.default_models())
    }

    async fn new_session(&self, opts: SessionOpenOptions) -> Result<OpenedSession, DriverError> {
        let session_id = Uuid::new_v4().to_string();
        let mcp_config_path = self.write_session_mcp_config(&session_id, &opts.mcp_servers)?;
        let default_model = self
            .cfg
            .models
            .first()
            .cloned()
            .unwrap_or_else(|| "claude-sonnet-4-6".to_string());
        if let Ok(mut g) = self.sessions.lock() {
            g.insert(
                session_id.clone(),
                ClaudeSessionState {
                    model_id: default_model,
                    session_started: false,
                    mcp_config_path,
                },
            );
        }
        Ok(OpenedSession {
            session_id,
            models: self.default_models(),
        })
    }

    async fn load_session(
        &self,
        session_id: &str,
        opts: SessionOpenOptions,
    ) -> Result<OpenedSession, DriverError> {
        if !self.is_known_session(session_id)? {
            return Err(DriverError::Rpc(format!(
                "claude session {session_id} is not initialized locally"
            )));
        }
        let mcp_config_path = self.write_session_mcp_config(session_id, &opts.mcp_servers)?;
        let default_model = self
            .cfg
            .models
            .first()
            .cloned()
            .unwrap_or_else(|| "claude-sonnet-4-6".to_string());
        if let Ok(mut g) = self.sessions.lock() {
            let prev_model = g.get(session_id).map(|s| s.model_id.clone());
            g.insert(
                session_id.to_string(),
                ClaudeSessionState {
                    model_id: prev_model.unwrap_or(default_model),
                    session_started: true,
                    mcp_config_path,
                },
            );
        }
        if let Ok(mut cs) = self.cancel_state.lock()
            && !cs.active_turns.contains_key(session_id)
        {
            cs.cancelled.remove(session_id);
        }
        Ok(OpenedSession {
            session_id: session_id.to_string(),
            models: self.default_models(),
        })
    }

    async fn set_model(&self, session_id: &str, model_id: &str) -> Result<(), DriverError> {
        if let Ok(mut g) = self.sessions.lock()
            && let Some(st) = g.get_mut(session_id)
        {
            st.model_id = model_id.to_string();
        }
        Ok(())
    }

    async fn prompt(
        &self,
        session_id: &str,
        blocks: Vec<PromptBlock>,
        timeout_ms: u64,
        on_update: UpdateCallback,
    ) -> Result<PromptOutcome, DriverError> {
        let sess = self
            .sessions
            .lock()
            .ok()
            .and_then(|g| g.get(session_id).cloned())
            .ok_or_else(|| DriverError::Rpc(format!("unknown claude session {session_id}")))?;

        if let Ok(mut cs) = self.cancel_state.lock() {
            if cs.cancelled.remove(session_id) {
                return Ok(cancelled_outcome());
            }
            cs.active_turns.insert(session_id.to_string(), None);
        }

        let mut prompt_parts = Vec::new();
        for b in &blocks {
            match b {
                PromptBlock::Text { text } => prompt_parts.push(text.clone()),
                PromptBlock::Image { mime_type, .. } => {
                    prompt_parts.push(format!("[attached inline image: {mime_type}]"));
                }
            }
        }
        let full_prompt = prompt_parts.join("\n\n");

        let (program, args, use_electron_node) = self.prompt_command_spec(&sess, session_id);
        let mut cmd = Command::new(&program);
        cmd.args(&args)
            .current_dir(&self.cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if self.is_qoder {
            scrub_nested_qoder_env(&mut cmd);
        }
        for &(k, v) in NON_INTERACTIVE_ENV {
            cmd.env(k, v);
        }
        if use_electron_node {
            cmd.env("ELECTRON_RUN_AS_NODE", "1");
        }
        for (k, v) in &self.extra_env {
            cmd.env(k, v);
        }
        configure_process_group(&mut cmd);

        let mut child = match cmd.spawn() {
            Ok(child) => child,
            Err(e) => {
                let was_cancelled = self
                    .cancel_state
                    .lock()
                    .map(|mut cs| {
                        cs.active_turns.remove(session_id);
                        cs.cancelled.remove(session_id)
                    })
                    .unwrap_or(false);
                if was_cancelled {
                    return Ok(cancelled_outcome());
                }
                return Err(DriverError::Spawn(format!(
                    "failed to spawn {program}: {e}"
                )));
            }
        };
        // Mark started on spawn so cancelled or interrupted turns retry with --resume.
        if let Ok(mut g) = self.sessions.lock()
            && let Some(st) = g.get_mut(session_id)
        {
            st.session_started = true;
        }
        let pid = child.id().unwrap_or(0);
        let cancelled_during_spawn = self
            .cancel_state
            .lock()
            .map(|mut cs| {
                if cs.cancelled.remove(session_id) {
                    cs.active_turns.remove(session_id);
                    true
                } else {
                    cs.active_turns.insert(session_id.to_string(), Some(pid));
                    false
                }
            })
            .unwrap_or(false);
        if cancelled_during_spawn {
            terminate_process_group(pid, 100).await;
            let _ = child.wait().await;
            return Ok(cancelled_outcome());
        }

        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(full_prompt.as_bytes()).await;
            let _ = stdin.flush().await;
            drop(stdin);
        }

        let (Some(stdout), Some(stderr)) = (child.stdout.take(), child.stderr.take()) else {
            let was_cancelled = self
                .cancel_state
                .lock()
                .map(|mut cs| {
                    cs.active_turns.remove(session_id);
                    cs.cancelled.remove(session_id)
                })
                .unwrap_or(false);
            terminate_process_group(pid, 100).await;
            let _ = child.wait().await;
            if was_cancelled {
                return Ok(cancelled_outcome());
            }
            return Err(DriverError::Spawn(
                "missing claude stdout or stderr".to_string(),
            ));
        };

        let stderr_task = tokio::spawn(async move {
            let mut err_str = String::new();
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(l)) = lines.next_line().await {
                if !err_str.is_empty() {
                    err_str.push('\n');
                }
                err_str.push_str(&l);
            }
            err_str
        });

        let read_flow = async {
            let mut lines = BufReader::new(stdout).lines();
            let mut streamed_any_text = false;
            let mut streamed_any_thought = false;
            let mut final_text = String::new();
            let mut assistant_fallback = String::new();
            let mut usage_out: Option<UpstreamUsage> = None;
            let mut is_err_result = false;

            while let Ok(Some(raw)) = lines.next_line().await {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let Ok(ev) = serde_json::from_str::<Value>(trimmed) else {
                    continue;
                };
                match ev.get("type").and_then(Value::as_str).unwrap_or("") {
                    "stream_event" => {
                        if let Some(delta) = ev
                            .get("event")
                            .and_then(|e| e.get("delta"))
                            .and_then(Value::as_object)
                        {
                            match delta.get("type").and_then(Value::as_str).unwrap_or("") {
                                "text_delta" => {
                                    if let Some(t) = delta.get("text").and_then(Value::as_str)
                                        && !t.is_empty()
                                    {
                                        streamed_any_text = true;
                                        on_update(json!({
                                            "sessionUpdate": "agent_message_chunk",
                                            "content": { "text": t }
                                        }));
                                    }
                                }
                                "thinking_delta" => {
                                    if let Some(t) = delta.get("thinking").and_then(Value::as_str)
                                        && !t.is_empty()
                                    {
                                        streamed_any_thought = true;
                                        on_update(json!({
                                            "sessionUpdate": "agent_thought_chunk",
                                            "content": { "text": t }
                                        }));
                                    }
                                }
                                _ => {}
                            }
                        }
                    }
                    "assistant" => {
                        if let Some(blocks) = ev
                            .get("message")
                            .and_then(|m| m.get("content"))
                            .and_then(Value::as_array)
                        {
                            for blk in blocks {
                                let bty = blk.get("type").and_then(Value::as_str).unwrap_or("");
                                if bty == "thinking"
                                    && !streamed_any_thought
                                    && let Some(th) = blk.get("thinking").and_then(Value::as_str)
                                    && !th.is_empty()
                                {
                                    on_update(json!({
                                        "sessionUpdate": "agent_thought_chunk",
                                        "content": { "text": th }
                                    }));
                                } else if bty == "text"
                                    && let Some(txt) = blk.get("text").and_then(Value::as_str)
                                    && !txt.is_empty()
                                {
                                    assistant_fallback.push_str(txt);
                                }
                            }
                        }
                    }
                    "result" => {
                        is_err_result = ev.get("is_error").and_then(Value::as_bool) == Some(true);
                        if let Some(r) = ev.get("result").and_then(Value::as_str) {
                            final_text = r.to_string();
                        }
                        if let Some(u) = ev.get("usage").and_then(Value::as_object) {
                            let input = u.get("input_tokens").and_then(Value::as_u64).unwrap_or(0);
                            let cached = u
                                .get("cache_read_input_tokens")
                                .and_then(Value::as_u64)
                                .unwrap_or(0);
                            let output =
                                u.get("output_tokens").and_then(Value::as_u64).unwrap_or(0);
                            let thought = u
                                .get("thinking_tokens")
                                .and_then(Value::as_u64)
                                .unwrap_or(0);
                            usage_out = Some(UpstreamUsage {
                                input_tokens: input,
                                cached_read_tokens: cached,
                                output_tokens: output,
                                thought_tokens: thought,
                                total_tokens: Some(input + cached + output),
                            });
                        }
                    }
                    _ => {}
                }
            }
            let status = child.wait().await;
            let stderr_text = stderr_task.await.unwrap_or_default();
            if final_text.is_empty() && !assistant_fallback.is_empty() {
                final_text = assistant_fallback.clone();
            }
            (
                status,
                stderr_text,
                final_text,
                usage_out,
                is_err_result,
                streamed_any_text,
            )
        };

        let timed_res = if timeout_ms > 0 {
            tokio::time::timeout(Duration::from_millis(timeout_ms), read_flow).await
        } else {
            Ok(read_flow.await)
        };

        let was_cancelled = self
            .cancel_state
            .lock()
            .map(|mut cs| {
                cs.active_turns.remove(session_id);
                cs.cancelled.remove(session_id)
            })
            .unwrap_or(false);

        if was_cancelled {
            terminate_process_group(pid, 100).await;
            let _ = child.wait().await;
            return Ok(cancelled_outcome());
        }

        let Ok((wait_res, stderr_text, final_text, usage_out, is_err_result, streamed_any_text)) =
            timed_res
        else {
            terminate_process_group(pid, 100).await;
            return Err(DriverError::Timeout("claude prompt timed out".to_string()));
        };

        let exit_ok = wait_res.as_ref().is_ok_and(|s| s.success());
        if !exit_ok || is_err_result {
            let stderr_trimmed = stderr_text.trim();
            let err_msg = if final_text.is_empty() {
                if stderr_trimmed.is_empty() {
                    "claude process exited without output".to_string()
                } else {
                    stderr_trimmed.to_string()
                }
            } else if is_err_result {
                final_text.clone()
            } else {
                let exit_desc = match &wait_res {
                    Ok(status) => status
                        .code()
                        .map(|code| format!("code {code}"))
                        .unwrap_or_else(|| format!("status {status}")),
                    Err(e) => format!("wait error: {e}"),
                };
                if stderr_trimmed.is_empty() {
                    format!("claude process exited with {exit_desc}")
                } else {
                    format!("claude process exited with {exit_desc}: {stderr_trimmed}")
                }
            };
            if sess.session_started
                && (is_missing_session_error(&err_msg) || is_missing_session_error(&stderr_text))
            {
                if let Ok(mut g) = self.sessions.lock()
                    && let Some(st) = g.get_mut(session_id)
                {
                    st.session_started = false;
                }
                if let Err(evict_err) = self.forget_known_session(session_id) {
                    return Err(DriverError::Rpc(format!(
                        "{err_msg} (failed to evict known session {session_id}: {evict_err})"
                    )));
                }
            }
            return Err(DriverError::Rpc(err_msg));
        }
        self.record_known_session(session_id)?;
        if !streamed_any_text && !final_text.is_empty() {
            on_update(json!({
                "sessionUpdate": "agent_message_chunk",
                "content": { "text": final_text }
            }));
        }

        Ok(PromptOutcome {
            response: final_text,
            stop_reason: Some("end_turn".to_string()),
            usage: usage_out,
            image_direct_supported: None,
        })
    }

    fn cancel(&self, session_id: &str) {
        let pid_opt = self.cancel_state.lock().ok().and_then(|mut cs| {
            cs.cancelled.insert(session_id.to_string());
            cs.active_turns.get(session_id).copied().flatten()
        });
        if let Some(pid) = pid_opt {
            tokio::spawn(async move {
                terminate_process_group(pid, 150).await;
            });
        }
    }

    async fn close_session(&self, session_id: &str, _timeout_ms: u64) {
        let removed = self
            .sessions
            .lock()
            .ok()
            .and_then(|mut g| g.remove(session_id));
        if let Ok(mut cs) = self.cancel_state.lock()
            && !cs.active_turns.contains_key(session_id)
        {
            cs.cancelled.remove(session_id);
        }
        if let Some(st) = removed
            && let Some(p) = st.mcp_config_path
        {
            let _ = fs::remove_file(p);
        }
    }

    async fn clean_saved_session(&self, session_id: &str) -> bool {
        self.close_session(session_id, 500).await;
        self.forget_known_session(session_id).is_ok()
    }

    async fn shutdown(&self) {
        let pids: Vec<u32> = self
            .cancel_state
            .lock()
            .map(|mut cs| cs.active_turns.drain().filter_map(|(_, pid)| pid).collect())
            .unwrap_or_default();
        for pid in pids {
            terminate_process_group(pid, 200).await;
        }
        let paths: Vec<PathBuf> = self
            .sessions
            .lock()
            .map(|mut g| g.drain().filter_map(|(_, st)| st.mcp_config_path).collect())
            .unwrap_or_default();
        for p in paths {
            let _ = fs::remove_file(p);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args_to_strings(args: &[OsString]) -> Vec<String> {
        args.iter()
            .map(|a| a.to_string_lossy().into_owned())
            .collect()
    }

    fn open_state(session_started: bool, mcp_config_path: Option<PathBuf>) -> ClaudeSessionState {
        ClaudeSessionState {
            model_id: "test-model".to_string(),
            session_started,
            mcp_config_path,
        }
    }

    fn driver_for(is_qoder: bool, bin: &str) -> Arc<ClaudeCodeHarnessDriver> {
        let molten = MoltenConfig::default();
        let cfg = ClaudeDriverConfig {
            bin: bin.to_string(),
            ..Default::default()
        };
        if is_qoder {
            ClaudeCodeHarnessDriver::with_qoder(
                &molten,
                &cfg,
                PathBuf::from("."),
                PathBuf::from("."),
                HashMap::new(),
            )
        } else {
            ClaudeCodeHarnessDriver::new(
                &molten,
                &cfg,
                PathBuf::from("."),
                PathBuf::from("."),
                HashMap::new(),
            )
        }
    }

    #[test]
    fn constructor_derives_qoder_mode_and_with_qoder_forces_it() {
        let molten = MoltenConfig::default();
        let claude_cfg = ClaudeDriverConfig::default();
        let claude_driver = ClaudeCodeHarnessDriver::new(
            &molten,
            &claude_cfg,
            PathBuf::from("."),
            PathBuf::from("."),
            HashMap::new(),
        );
        assert!(!claude_driver.is_qoder());

        let qoder_molten = MoltenConfig {
            upstream: "qoder".to_string(),
            ..Default::default()
        };
        let qoder_driver = ClaudeCodeHarnessDriver::new(
            &qoder_molten,
            &ClaudeDriverConfig::qoder_default(),
            PathBuf::from("."),
            PathBuf::from("."),
            HashMap::new(),
        );
        assert!(qoder_driver.is_qoder());

        let forced = ClaudeCodeHarnessDriver::with_qoder(
            &molten,
            &claude_cfg,
            PathBuf::from("."),
            PathBuf::from("."),
            HashMap::new(),
        );
        assert!(forced.is_qoder());
    }

    #[test]
    fn claude_mode_keeps_claude_only_flags() {
        let driver = driver_for(false, "claude");
        let sess = open_state(false, None);
        let (program, args, use_electron_node) = driver.prompt_command_spec(&sess, "sid-claude");
        let args = args_to_strings(&args);
        assert_eq!(program, "claude");
        assert!(!use_electron_node);
        assert!(args.contains(&"--verbose".to_string()));
        assert!(args.contains(&"--include-partial-messages".to_string()));
        assert!(!args.contains(&"--setting-sources".to_string()));
        assert!(!args.contains(&"--disallowed-tools".to_string()));
        let tools_pos = args
            .iter()
            .position(|a| a == "--tools")
            .expect("--tools arg");
        assert_eq!(args.get(tools_pos + 1).map(String::as_str), Some(""));
        let sid_pos = args
            .iter()
            .position(|a| a == "--session-id")
            .expect("--session-id arg");
        assert_eq!(
            args.get(sid_pos + 1).map(String::as_str),
            Some("sid-claude")
        );
    }

    #[test]
    fn qoder_mode_uses_native_reasoning_flags_without_claude_only_options() {
        let driver = driver_for(true, "/opt/molten-tests/qoder-stub");
        let mcp = PathBuf::from("/tmp/molten-mcp.json");
        let mcp_str = mcp.to_string_lossy().into_owned();
        let sess = open_state(false, Some(mcp));
        let (program, args, use_electron_node) = driver.prompt_command_spec(&sess, "sid-qoder");
        let args = args_to_strings(&args);
        assert_eq!(program, "/opt/molten-tests/qoder-stub");
        assert!(!use_electron_node);
        assert!(!args.contains(&"--verbose".to_string()));
        assert!(!args.contains(&"--include-partial-messages".to_string()));
        let setting_pos = args
            .iter()
            .position(|a| a == "--setting-sources")
            .expect("--setting-sources arg");
        assert_eq!(args.get(setting_pos + 1).map(String::as_str), Some("user"));
        let disallowed_pos = args
            .iter()
            .position(|a| a == "--disallowed-tools")
            .expect("--disallowed-tools arg");
        assert_eq!(
            args.get(disallowed_pos + 1).map(String::as_str),
            Some("WebSearch,WebFetch,ImageSearch")
        );
        let tools_pos = args
            .iter()
            .position(|a| a == "--tools")
            .expect("--tools arg");
        assert_eq!(args.get(tools_pos + 1).map(String::as_str), Some(""));
        assert!(args.contains(&"--strict-mcp-config".to_string()));
        let mcp_pos = args
            .iter()
            .position(|a| a == "--mcp-config")
            .expect("--mcp-config arg");
        assert_eq!(
            args.get(mcp_pos + 1).map(String::as_str),
            Some(&mcp_str[..])
        );
        let sid_pos = args
            .iter()
            .position(|a| a == "--session-id")
            .expect("--session-id arg");
        assert_eq!(args.get(sid_pos + 1).map(String::as_str), Some("sid-qoder"));
        assert!(!args.contains(&"--resume".to_string()));

        let resumed = open_state(true, None);
        let (_, resumed_args, _) = driver.prompt_command_spec(&resumed, "sid-qoder");
        let resumed_args = args_to_strings(&resumed_args);
        assert!(resumed_args.contains(&"--resume".to_string()));
        assert!(!resumed_args.contains(&"--session-id".to_string()));
    }

    #[test]
    fn resolve_qoder_binary_passes_explicit_scripts_through() {
        let (program, prefix, use_electron) =
            resolve_qoder_reasoning_binary("/tmp/molten-test/qoder-wrapper.sh");
        assert_eq!(program, "/tmp/molten-test/qoder-wrapper.sh");
        assert!(prefix.is_empty());
        assert!(!use_electron);
    }

    #[test]
    fn resolve_qoder_binary_prefers_env_pair_then_app_pair_then_fallback() {
        let dir = tempfile::tempdir().expect("tempdir");
        let env_electron = dir.path().join("electron");
        let env_worker = dir.path().join("worker.js");
        let app_electron = dir.path().join("AppElectron");
        let app_worker = dir.path().join("app-worker.js");
        fs::write(&env_electron, "#!/bin/sh\n").expect("write env electron");
        fs::write(&env_worker, "// worker\n").expect("write env worker");
        fs::write(&app_electron, "#!/bin/sh\n").expect("write app electron");
        fs::write(&app_worker, "// app worker\n").expect("write app worker");
        let env_electron_str = env_electron.to_string_lossy().into_owned();
        let env_worker_str = env_worker.to_string_lossy().into_owned();
        let app_electron_str = app_electron.to_string_lossy().into_owned();
        let app_worker_str = app_worker.to_string_lossy().into_owned();

        let env_resolved = resolve_qoder_reasoning_binary_with(
            "qodercli",
            Some(env_electron.as_os_str()),
            Some(env_worker.as_os_str()),
            &app_electron_str,
            &app_worker_str,
        );
        assert_eq!(
            env_resolved,
            (env_electron_str.clone(), vec![env_worker_str.clone()], true)
        );

        let app_resolved = resolve_qoder_reasoning_binary_with(
            "qodercli",
            Some(OsStr::new("/nonexistent/electron")),
            Some(OsStr::new("/nonexistent/worker.js")),
            &app_electron_str,
            &app_worker_str,
        );
        assert_eq!(app_resolved, (app_electron_str, vec![app_worker_str], true));

        let fallback = resolve_qoder_reasoning_binary_with(
            "qodercli",
            None,
            None,
            "/nonexistent/Qoder",
            "/nonexistent/worker.js",
        );
        assert_eq!(fallback, ("qodercli".to_string(), Vec::new(), false));
    }

    #[test]
    fn nested_qoder_env_key_classification_keeps_molten_overrides() {
        for key in [
            "QODER",
            "QODER_CLI_SESSION",
            "QODER_API_KEY",
            "__QODER_INTERNAL",
        ] {
            assert!(is_nested_qoder_env_key(key), "key={key}");
        }
        for key in [
            "MOLTEN_QODER_ELECTRON_BIN",
            "MOLTEN_QODER_WORKER_JS",
            "MOLTEN_QODER_KEEP",
            "PATH",
            "X_QODER_FLAG",
        ] {
            assert!(!is_nested_qoder_env_key(key), "key={key}");
        }
    }

    #[cfg(unix)]
    struct EnvVarGuard {
        saved: Vec<(String, Option<OsString>)>,
    }

    #[cfg(unix)]
    impl EnvVarGuard {
        #[allow(unsafe_code)]
        fn set(vars: &[(&str, &str)]) -> Self {
            let mut saved = Vec::new();
            for (k, v) in vars {
                saved.push(((*k).to_string(), std::env::var_os(k)));
                // SAFETY: only this test module's unix e2e test mutates env vars and no other
                // test in the crate reads these variables.
                unsafe {
                    std::env::set_var(k, v);
                }
            }
            Self { saved }
        }
    }

    #[cfg(unix)]
    impl Drop for EnvVarGuard {
        #[allow(unsafe_code)]
        fn drop(&mut self) {
            for (k, old) in self.saved.drain(..) {
                match old {
                    Some(v) => unsafe {
                        std::env::set_var(&k, v);
                    },
                    None => unsafe {
                        std::env::remove_var(&k);
                    },
                }
            }
        }
    }

    #[cfg(unix)]
    async fn prompt_with_timeout(
        driver: &Arc<ClaudeCodeHarnessDriver>,
        session_id: &str,
        blocks: Vec<PromptBlock>,
        timeout_ms: u64,
        on_update: UpdateCallback,
    ) -> Result<PromptOutcome, DriverError> {
        tokio::time::timeout(
            Duration::from_secs(3),
            driver.prompt(session_id, blocks, timeout_ms, on_update),
        )
        .await
        .expect("driver prompt must finish before 3s test timeout")
    }

    #[cfg(unix)]
    fn write_fake_qoder_script(dir: &Path, name: &str) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let path = dir.join(name);
        let body = r#"#!/bin/sh
LOG="${FAKE_QODER_LOG}"
{
  printf 'ARGS:'
  for a in "$@"; do
    printf ' [%s]' "$a"
  done
  printf '\n'
  printf 'ENV QODER_CLI_SESSION=%s\n' "${QODER_CLI_SESSION-__unset__}"
  printf 'ENV __QODER_INTERNAL=%s\n' "${__QODER_INTERNAL-__unset__}"
  printf 'ENV MOLTEN_QODER_KEEP=%s\n' "${MOLTEN_QODER_KEEP-__unset__}"
  printf 'ENV ELECTRON_RUN_AS_NODE=%s\n' "${ELECTRON_RUN_AS_NODE-__unset__}"
  printf 'ENV GIT_TERMINAL_PROMPT=%s\n' "${GIT_TERMINAL_PROMPT-__unset__}"
  printf 'ENV EXTRA_MARKER=%s\n' "${EXTRA_MARKER-__unset__}"
  printf '%s\n' '---'
} >> "$LOG"
cat <<'JSON'
{"type":"stream_event","event":{"delta":{"type":"text_delta","text":"hello "}}}
{"type":"result","result":"hello from qoder","is_error":false,"usage":{"input_tokens":11,"cache_read_input_tokens":2,"output_tokens":7,"thinking_tokens":3}}
JSON
"#;
        fs::write(&path, body).expect("write fake qoder script");
        let mut perms = fs::metadata(&path)
            .expect("fake script metadata")
            .permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&path, perms).expect("chmod fake qoder script");
        path
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn with_qoder_runs_fake_binary_scrubbing_nested_env_and_parses_stream_json() {
        let dir = tempfile::tempdir().expect("tempdir");
        let log_path = dir.path().join("invocations.log");
        let log_path_str = log_path.to_string_lossy().into_owned();
        let script = write_fake_qoder_script(dir.path(), "fake-qoder.sh");
        let script_str = script.to_string_lossy().into_owned();
        let electron_script = write_fake_qoder_script(dir.path(), "fake-electron");
        let electron_str = electron_script.to_string_lossy().into_owned();
        let electron_log = dir.path().join("electron.log");
        let electron_log_str = electron_log.to_string_lossy().into_owned();
        let worker = dir.path().join("worker.js");
        fs::write(&worker, "// fake worker entry\n").expect("write fake worker");
        let worker_str = worker.to_string_lossy().into_owned();

        let _env = EnvVarGuard::set(&[
            ("QODER_CLI_SESSION", "inherited-session"),
            ("__QODER_INTERNAL", "inherited-secret"),
            ("MOLTEN_QODER_KEEP", "keep-me"),
            ("MOLTEN_QODER_ELECTRON_BIN", &electron_str),
            ("MOLTEN_QODER_WORKER_JS", &worker_str),
        ]);

        let molten = MoltenConfig::default();
        let cfg = ClaudeDriverConfig {
            bin: script_str.clone(),
            ..Default::default()
        };
        let mut extra_env = HashMap::new();
        extra_env.insert("FAKE_QODER_LOG".to_string(), log_path_str);
        extra_env.insert("EXTRA_MARKER".to_string(), "from-extra".to_string());
        let driver = ClaudeCodeHarnessDriver::with_qoder(
            &molten,
            &cfg,
            dir.path().join("state"),
            dir.path().to_path_buf(),
            extra_env.clone(),
        );
        assert!(driver.is_qoder());

        let opened = driver
            .new_session(SessionOpenOptions::default())
            .await
            .expect("open session");
        let session_id = opened.session_id.clone();
        let updates = Arc::new(Mutex::new(Vec::<Value>::new()));
        let updates_cb = updates.clone();
        let first = prompt_with_timeout(
            &driver,
            &session_id,
            vec![PromptBlock::Text {
                text: "first question".to_string(),
            }],
            10_000,
            Box::new(move |v| {
                if let Ok(mut g) = updates_cb.lock() {
                    g.push(v);
                }
            }),
        )
        .await
        .expect("first prompt");
        assert_eq!(first.response, "hello from qoder");
        assert_eq!(first.stop_reason.as_deref(), Some("end_turn"));
        let usage = first.usage.expect("usage");
        assert_eq!(usage.input_tokens, 11);
        assert_eq!(usage.cached_read_tokens, 2);
        assert_eq!(usage.output_tokens, 7);
        assert_eq!(usage.thought_tokens, 3);
        assert!(
            updates
                .lock()
                .expect("updates lock")
                .iter()
                .any(|u| u.get("sessionUpdate").and_then(Value::as_str)
                    == Some("agent_message_chunk")),
            "expected streamed text update"
        );

        let second = prompt_with_timeout(
            &driver,
            &session_id,
            vec![PromptBlock::Text {
                text: "second question".to_string(),
            }],
            10_000,
            Box::new(|_| {}),
        )
        .await
        .expect("second prompt");
        assert_eq!(second.response, "hello from qoder");

        let log = fs::read_to_string(&log_path).expect("read invocation log");
        let records: Vec<&str> = log
            .split("---\n")
            .filter(|s| !s.trim().is_empty())
            .collect();
        assert_eq!(records.len(), 2, "log={log}");
        assert!(
            records[0].contains(&format!("[--session-id] [{session_id}]")),
            "log={log}"
        );
        assert!(
            records[1].contains(&format!("[--resume] [{session_id}]")),
            "log={log}"
        );
        for record in &records {
            assert!(!record.contains("[--verbose]"), "log={log}");
            assert!(
                !record.contains("[--include-partial-messages]"),
                "log={log}"
            );
            assert!(record.contains("[--setting-sources] [user]"), "log={log}");
            assert!(
                record.contains("[--disallowed-tools] [WebSearch,WebFetch,ImageSearch]"),
                "log={log}"
            );
            assert!(
                record.contains("ENV QODER_CLI_SESSION=__unset__"),
                "log={log}"
            );
            assert!(
                record.contains("ENV __QODER_INTERNAL=__unset__"),
                "log={log}"
            );
            assert!(
                record.contains("ENV MOLTEN_QODER_KEEP=keep-me"),
                "log={log}"
            );
            assert!(
                record.contains("ENV ELECTRON_RUN_AS_NODE=__unset__"),
                "log={log}"
            );
            assert!(record.contains("ENV GIT_TERMINAL_PROMPT=0"), "log={log}");
            assert!(record.contains("ENV EXTRA_MARKER=from-extra"), "log={log}");
        }

        assert_eq!(
            resolve_qoder_reasoning_binary("qoder"),
            (electron_str.clone(), vec![worker_str.clone()], true)
        );

        let electron_cfg = ClaudeDriverConfig {
            bin: "qoder".to_string(),
            ..Default::default()
        };
        let mut electron_env = extra_env;
        electron_env.insert("FAKE_QODER_LOG".to_string(), electron_log_str);
        let electron_driver = ClaudeCodeHarnessDriver::with_qoder(
            &molten,
            &electron_cfg,
            dir.path().join("state-electron"),
            dir.path().to_path_buf(),
            electron_env,
        );
        let electron_opened = electron_driver
            .new_session(SessionOpenOptions::default())
            .await
            .expect("open electron session");
        let electron_outcome = prompt_with_timeout(
            &electron_driver,
            &electron_opened.session_id,
            vec![PromptBlock::Text {
                text: "electron question".to_string(),
            }],
            10_000,
            Box::new(|_| {}),
        )
        .await
        .expect("electron prompt");
        assert_eq!(electron_outcome.response, "hello from qoder");
        let electron_log_text = fs::read_to_string(&electron_log).expect("read electron log");
        assert!(
            electron_log_text.contains(&format!(
                "ARGS: [{worker_str}] [-p] [--output-format] [stream-json] [--setting-sources] [user]"
            )),
            "log={electron_log_text}"
        );
        assert!(
            electron_log_text.contains("ENV ELECTRON_RUN_AS_NODE=1"),
            "log={electron_log_text}"
        );
        assert!(
            electron_log_text.contains("ENV QODER_CLI_SESSION=__unset__"),
            "log={electron_log_text}"
        );
    }

    fn assert_no_known_session_json_files(state_dir: &Path) {
        let Ok(entries) = fs::read_dir(state_dir) else {
            return;
        };
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            assert!(
                !(name.contains("known-sessions") && name.ends_with(".json")),
                "unexpected legacy known-sessions json file: {name}"
            );
        }
    }

    fn load_scope_sessions(
        state_dir: &Path,
        scope_key: &str,
    ) -> std::collections::BTreeSet<String> {
        StateDb::open(state_dir)
            .expect("open state db")
            .load_driver_known_sessions(scope_key)
            .expect("load driver_known_sessions")
    }

    #[tokio::test]
    async fn load_session_rejects_uninitialized_session_without_writing_mcp_config() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state_dir = dir.path().join("state");
        let molten = MoltenConfig::default();
        let cfg = ClaudeDriverConfig::default();
        let driver = ClaudeCodeHarnessDriver::new(
            &molten,
            &cfg,
            state_dir.clone(),
            dir.path().to_path_buf(),
            HashMap::new(),
        );

        let err = driver
            .load_session(
                "foreign-session-id",
                SessionOpenOptions {
                    mcp_servers: vec![json!({
                        "name": "local_mcp",
                        "command": "/bin/echo",
                        "args": []
                    })],
                    ..Default::default()
                },
            )
            .await
            .expect_err("uninitialized session must be rejected");
        assert!(err.is_session_rebuild_eligible(), "err={err}");
        assert!(err.to_string().contains("foreign-session-id"), "err={err}");
        assert!(
            !state_dir
                .join("claude-mcp")
                .join("mcp-foreign-session-id.json")
                .exists(),
            "rejected load_session must not write mcp config"
        );
        assert!(
            !state_db_path(&state_dir).exists(),
            "rejected load_session on cold dir must not create state.db"
        );

        let opened = driver
            .new_session(SessionOpenOptions::default())
            .await
            .expect("new_session");
        let unstarted_err = driver
            .load_session(&opened.session_id, SessionOpenOptions::default())
            .await
            .expect_err("new_session before first prompt must not be resumable");
        assert!(unstarted_err.is_session_rebuild_eligible());
        assert!(!state_db_path(&state_dir).exists());
        assert_no_known_session_json_files(&state_dir);
    }

    #[tokio::test]
    async fn known_sessions_corrupted_db_surfaces_error_and_blank_ids_rejected() {
        let dir = tempfile::tempdir().expect("tempdir");
        let corrupt_dir = dir.path().join("corrupt-state");
        fs::create_dir_all(&corrupt_dir).expect("mkdir corrupt state");
        fs::write(state_db_path(&corrupt_dir), "{corrupted json").expect("write corrupt state.db");
        let molten = MoltenConfig::default();
        let cfg = ClaudeDriverConfig::default();

        let corrupt_driver = ClaudeCodeHarnessDriver::new(
            &molten,
            &cfg,
            corrupt_dir.clone(),
            dir.path().to_path_buf(),
            HashMap::new(),
        );
        let corrupt_err = corrupt_driver
            .load_session("sid-1", SessionOpenOptions::default())
            .await
            .expect_err("corrupted state.db must surface storage error");
        assert!(
            corrupt_err.to_string().contains("state db"),
            "unexpected err: {corrupt_err}"
        );
        assert_no_known_session_json_files(&corrupt_dir);

        let valid_dir = dir.path().join("valid-state");
        let db = StateDb::open(&valid_dir).expect("open valid state db");
        db.insert_driver_known_session(CLAUDE_SCOPE_KEY, "sid-1")
            .expect("insert sid-1");
        db.insert_driver_known_session(CLAUDE_SCOPE_KEY, "")
            .expect("insert empty");
        db.insert_driver_known_session(CLAUDE_SCOPE_KEY, "   ")
            .expect("insert blank");

        let valid_driver = ClaudeCodeHarnessDriver::new(
            &molten,
            &cfg,
            valid_dir.clone(),
            dir.path().to_path_buf(),
            HashMap::new(),
        );
        assert!(
            valid_driver
                .load_session("sid-1", SessionOpenOptions::default())
                .await
                .is_ok()
        );
        assert!(
            valid_driver
                .load_session("", SessionOpenOptions::default())
                .await
                .is_err()
        );
        assert!(
            valid_driver
                .load_session("   ", SessionOpenOptions::default())
                .await
                .is_err()
        );
        assert_no_known_session_json_files(&valid_dir);
    }

    #[test]
    fn missing_session_error_classifier_avoids_false_positives() {
        for msg in [
            "No conversation found with session ID: abc-123",
            "Error: Session abc not found",
            "conversation does not exist",
            "no such session: xyz",
            "unknown session xyz",
            "no session found",
        ] {
            assert!(is_missing_session_error(msg), "expected match: {msg}");
        }
        for msg in [
            "HTTP 401 Unauthorized: invalid api key",
            "model not found",
            "file not found: foo.rs",
            "claude process exited without output",
            "quota exceeded",
        ] {
            assert!(!is_missing_session_error(msg), "unexpected match: {msg}");
        }
    }

    #[test]
    fn is_missing_session_error_matches_all_canonical_patterns() {
        for msg in [
            "No conversation found with session ID: id",
            "No session found for id",
            "No such session: id",
            "No such conversation: id",
            "Unknown session: id",
        ] {
            assert!(
                is_missing_session_error(msg),
                "expected missing session match: {msg}"
            );
        }
        assert!(!is_missing_session_error("permission denied"));
    }

    #[cfg(unix)]
    fn write_mode_fake_claude_script(dir: &Path, name: &str) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let path = dir.join(name);
        let body = r#"#!/bin/sh
LOG="${FAKE_CLI_LOG}"
MODE="ok"
if [ -n "${FAKE_CLI_MODE_FILE:-}" ] && [ -f "${FAKE_CLI_MODE_FILE}" ]; then
  MODE="$(cat "${FAKE_CLI_MODE_FILE}")"
fi
{
  printf 'ARGS:'
  for a in "$@"; do
    printf ' [%s]' "$a"
  done
  printf '\n'
} >> "$LOG"
cat >/dev/null
case "$MODE" in
  fail_generic)
    printf '%s\n' 'HTTP 401 Unauthorized: invalid api key' >&2
    exit 1
    ;;
  fail_missing_stderr)
    printf '%s\n' 'No conversation found with session ID: missing' >&2
    exit 1
    ;;
  fail_missing_result)
    printf '%s\n' '{"type":"result","is_error":true,"result":"No conversation found with session ID: missing"}'
    exit 0
    ;;
  sleep_timeout)
    exec sleep 5
    ;;
  exit_nonzero_with_text)
    printf '%s\n' '{"type":"assistant","message":{"content":[{"type":"text","text":"partial assistant text"}]}}'
    printf '%s\n' 'fatal crash after assistant text' >&2
    exit 1
    ;;
  exit_nonzero_with_text_quiet)
    printf '%s\n' '{"type":"assistant","message":{"content":[{"type":"text","text":"partial assistant text"}]}}'
    exit 1
    ;;
  *)
    printf '%s\n' '{"type":"result","result":"ok","is_error":false}'
    exit 0
    ;;
esac
"#;
        fs::write(&path, body).expect("write mode fake claude script");
        let mut perms = fs::metadata(&path).expect("metadata").permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&path, perms).expect("chmod mode fake claude script");
        path
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn known_session_persists_across_driver_restart_and_isolates_state_dirs() {
        use std::collections::BTreeSet;
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("tempdir");
        let state_a = dir.path().join("state-a");
        let state_b = dir.path().join("state-b");
        let log_path = dir.path().join("calls.log");
        let mode_file = dir.path().join("mode");
        let script = write_mode_fake_claude_script(dir.path(), "fake-claude-mode.sh");
        let molten = MoltenConfig::default();
        let cfg = ClaudeDriverConfig {
            bin: script.to_string_lossy().into_owned(),
            ..Default::default()
        };
        let extra_env = HashMap::from([
            (
                "FAKE_CLI_LOG".to_string(),
                log_path.to_string_lossy().into_owned(),
            ),
            (
                "FAKE_CLI_MODE_FILE".to_string(),
                mode_file.to_string_lossy().into_owned(),
            ),
        ]);

        let driver1 = ClaudeCodeHarnessDriver::new(
            &molten,
            &cfg,
            state_a.clone(),
            dir.path().to_path_buf(),
            extra_env.clone(),
        );

        fs::write(&mode_file, "fail_generic").expect("write mode fail_generic");
        let failed_opened = driver1
            .new_session(SessionOpenOptions::default())
            .await
            .expect("new failed session");
        assert!(
            prompt_with_timeout(
                &driver1,
                &failed_opened.session_id,
                vec![PromptBlock::Text {
                    text: "hello".to_string(),
                }],
                5_000,
                Box::new(|_| {}),
            )
            .await
            .is_err()
        );
        assert!(
            !state_db_path(&state_a).exists(),
            "failed first prompt must not create state.db or persist session"
        );
        assert_no_known_session_json_files(&state_a);
        assert!(
            driver1
                .load_session(&failed_opened.session_id, SessionOpenOptions::default())
                .await
                .is_err()
        );

        fs::write(&mode_file, "ok").expect("write mode ok");
        let opened = driver1
            .new_session(SessionOpenOptions::default())
            .await
            .expect("new_session");
        let sid = opened.session_id;
        let out1 = prompt_with_timeout(
            &driver1,
            &sid,
            vec![PromptBlock::Text {
                text: "turn 1".to_string(),
            }],
            5_000,
            Box::new(|_| {}),
        )
        .await
        .expect("first prompt");
        assert_eq!(out1.response, "ok");

        assert_eq!(
            load_scope_sessions(&state_a, CLAUDE_SCOPE_KEY),
            BTreeSet::from([sid.clone()])
        );
        let mode = fs::metadata(state_db_path(&state_a))
            .expect("state.db metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "state.db must be 0600, got {mode:o}");
        assert_no_known_session_json_files(&state_a);

        driver1.close_session(&sid, 500).await;
        assert!(
            driver1
                .load_session(&sid, SessionOpenOptions::default())
                .await
                .is_ok(),
            "close_session must preserve persisted CLI session"
        );
        tokio::time::timeout(Duration::from_secs(3), driver1.shutdown())
            .await
            .expect("driver shutdown must finish before 3s test timeout");

        let driver2 = ClaudeCodeHarnessDriver::new(
            &molten,
            &cfg,
            state_a.clone(),
            dir.path().to_path_buf(),
            extra_env.clone(),
        );
        driver2
            .load_session(&sid, SessionOpenOptions::default())
            .await
            .expect("restarted driver should load persisted session");
        let out2 = prompt_with_timeout(
            &driver2,
            &sid,
            vec![PromptBlock::Text {
                text: "turn 2".to_string(),
            }],
            5_000,
            Box::new(|_| {}),
        )
        .await
        .expect("resumed prompt");
        assert_eq!(out2.response, "ok");

        let log_text = fs::read_to_string(&log_path).expect("read log");
        let lines: Vec<&str> = log_text.lines().collect();
        assert_eq!(lines.len(), 3, "log={log_text}");
        assert!(
            lines[1].contains(&format!("[--session-id] [{sid}]")),
            "log={log_text}"
        );
        assert!(
            lines[2].contains(&format!("[--resume] [{sid}]")),
            "log={log_text}"
        );

        let driver3 = ClaudeCodeHarnessDriver::new(
            &molten,
            &cfg,
            state_b.clone(),
            dir.path().to_path_buf(),
            extra_env.clone(),
        );
        assert!(
            driver3
                .load_session(&sid, SessionOpenOptions::default())
                .await
                .is_err(),
            "different state_dir must not see session"
        );
        assert!(!state_db_path(&state_b).exists());
        assert_no_known_session_json_files(&state_b);

        assert!(driver2.clean_saved_session(&sid).await);
        assert!(
            driver2
                .load_session(&sid, SessionOpenOptions::default())
                .await
                .is_err()
        );
        assert!(load_scope_sessions(&state_a, CLAUDE_SCOPE_KEY).is_empty());
        assert_no_known_session_json_files(&state_a);

        let driver4 = ClaudeCodeHarnessDriver::new(
            &molten,
            &cfg,
            state_a.clone(),
            dir.path().to_path_buf(),
            extra_env,
        );
        assert!(
            driver4
                .load_session(&sid, SessionOpenOptions::default())
                .await
                .is_err()
        );
        assert_no_known_session_json_files(&state_a);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn resume_missing_session_error_evicts_known_session_from_memory_and_db() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state_a = dir.path().join("state-a");
        let state_b = dir.path().join("state-b");
        let log_path = dir.path().join("evict.log");
        let mode_file = dir.path().join("mode");
        let script = write_mode_fake_claude_script(dir.path(), "fake-claude-evict.sh");
        let molten = MoltenConfig::default();
        let cfg = ClaudeDriverConfig {
            bin: script.to_string_lossy().into_owned(),
            ..Default::default()
        };
        let extra_env = HashMap::from([
            (
                "FAKE_CLI_LOG".to_string(),
                log_path.to_string_lossy().into_owned(),
            ),
            (
                "FAKE_CLI_MODE_FILE".to_string(),
                mode_file.to_string_lossy().into_owned(),
            ),
        ]);

        let sid_a = "sid-stderr";
        StateDb::open(&state_a)
            .expect("open state-a")
            .insert_driver_known_session(CLAUDE_SCOPE_KEY, sid_a)
            .expect("seed state-a");

        let driver_a = ClaudeCodeHarnessDriver::new(
            &molten,
            &cfg,
            state_a.clone(),
            dir.path().to_path_buf(),
            extra_env.clone(),
        );
        driver_a
            .load_session(sid_a, SessionOpenOptions::default())
            .await
            .expect("seeded load_session");

        fs::write(&mode_file, "fail_generic").expect("write fail_generic");
        let auth_err = prompt_with_timeout(
            &driver_a,
            sid_a,
            vec![PromptBlock::Text {
                text: "auth fail".to_string(),
            }],
            5_000,
            Box::new(|_| {}),
        )
        .await
        .expect_err("auth error must surface");
        assert!(auth_err.is_auth_error(), "err={auth_err}");
        assert!(
            driver_a
                .load_session(sid_a, SessionOpenOptions::default())
                .await
                .is_ok(),
            "non-missing-session error must not evict known session"
        );

        fs::write(&mode_file, "fail_missing_stderr").expect("write fail_missing_stderr");
        let missing_err = prompt_with_timeout(
            &driver_a,
            sid_a,
            vec![PromptBlock::Text {
                text: "stale resume".to_string(),
            }],
            5_000,
            Box::new(|_| {}),
        )
        .await
        .expect_err("missing session must fail");
        assert!(missing_err.is_session_rebuild_eligible());
        assert!(
            driver_a
                .load_session(sid_a, SessionOpenOptions::default())
                .await
                .is_err()
        );
        assert!(load_scope_sessions(&state_a, CLAUDE_SCOPE_KEY).is_empty());
        assert_no_known_session_json_files(&state_a);
        let driver_a_rebuilt = ClaudeCodeHarnessDriver::new(
            &molten,
            &cfg,
            state_a.clone(),
            dir.path().to_path_buf(),
            extra_env.clone(),
        );
        assert!(
            driver_a_rebuilt
                .load_session(sid_a, SessionOpenOptions::default())
                .await
                .is_err()
        );

        fs::write(&mode_file, "ok").expect("write mode ok");
        let ok_updates = Arc::new(Mutex::new(Vec::<Value>::new()));
        let ok_updates_cb = Arc::clone(&ok_updates);
        let ok_outcome = prompt_with_timeout(
            &driver_a,
            sid_a,
            vec![PromptBlock::Text {
                text: "fresh start after eviction".to_string(),
            }],
            5_000,
            Box::new(move |ev| ok_updates_cb.lock().expect("lock ok updates").push(ev)),
        )
        .await
        .expect("retry after eviction should start with --session-id");
        assert_eq!(ok_outcome.response, "ok");
        assert_eq!(
            *ok_updates.lock().expect("lock ok updates"),
            vec![json!({
                "sessionUpdate": "agent_message_chunk",
                "content": { "text": "ok" }
            })]
        );
        let log_text = fs::read_to_string(&log_path).expect("read log");
        let lines: Vec<&str> = log_text.lines().collect();
        assert_eq!(lines.len(), 3, "log={log_text}");
        assert!(
            lines[1].contains(&format!("[--resume] [{sid_a}]")),
            "log={log_text}"
        );
        assert!(
            lines[2].contains(&format!("[--session-id] [{sid_a}]")),
            "log={log_text}"
        );
        assert_no_known_session_json_files(&state_a);

        let sid_b = "sid-result";
        StateDb::open(&state_b)
            .expect("open state-b")
            .insert_driver_known_session(CLAUDE_SCOPE_KEY, sid_b)
            .expect("seed state-b");
        let driver_b = ClaudeCodeHarnessDriver::new(
            &molten,
            &cfg,
            state_b.clone(),
            dir.path().to_path_buf(),
            extra_env.clone(),
        );
        driver_b
            .load_session(sid_b, SessionOpenOptions::default())
            .await
            .expect("seeded load_session b");
        fs::write(&mode_file, "fail_missing_result").expect("write fail_missing_result");
        let result_updates = Arc::new(Mutex::new(Vec::<Value>::new()));
        let result_updates_cb = Arc::clone(&result_updates);
        let result_err = prompt_with_timeout(
            &driver_b,
            sid_b,
            vec![PromptBlock::Text {
                text: "stale resume result".to_string(),
            }],
            5_000,
            Box::new(move |ev| {
                result_updates_cb
                    .lock()
                    .expect("lock result updates")
                    .push(ev)
            }),
        )
        .await
        .expect_err("is_error result missing session must fail");
        assert!(result_err.is_session_rebuild_eligible());
        assert!(
            matches!(
                &result_err,
                DriverError::Rpc(msg) if msg == "No conversation found with session ID: missing"
            ),
            "unexpected error: {result_err:?}"
        );
        assert!(
            result_updates
                .lock()
                .expect("lock result updates")
                .is_empty(),
            "missing session is_error result must not emit assistant text updates"
        );
        assert!(
            driver_b
                .load_session(sid_b, SessionOpenOptions::default())
                .await
                .is_err()
        );
        assert!(load_scope_sessions(&state_b, CLAUDE_SCOPE_KEY).is_empty());
        assert_no_known_session_json_files(&state_b);
        let driver_b_rebuilt = ClaudeCodeHarnessDriver::new(
            &molten,
            &cfg,
            state_b.clone(),
            dir.path().to_path_buf(),
            extra_env,
        );
        assert!(
            driver_b_rebuilt
                .load_session(sid_b, SessionOpenOptions::default())
                .await
                .is_err()
        );
        assert_no_known_session_json_files(&state_b);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn known_session_storage_errors_propagate_without_swallowing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let log_path = dir.path().join("storage-err.log");
        let mode_file = dir.path().join("mode");
        let script = write_mode_fake_claude_script(dir.path(), "fake-cli-storage-err.sh");
        let molten = MoltenConfig::default();
        let cfg = ClaudeDriverConfig {
            bin: script.to_string_lossy().into_owned(),
            ..Default::default()
        };
        let extra_env = HashMap::from([
            (
                "FAKE_CLI_LOG".to_string(),
                log_path.to_string_lossy().into_owned(),
            ),
            (
                "FAKE_CLI_MODE_FILE".to_string(),
                mode_file.to_string_lossy().into_owned(),
            ),
        ]);

        // Replace state.db with a directory so StateDb::open fails deterministically.
        let blocked_state = dir.path().join("blocked-state");
        fs::create_dir_all(state_db_path(&blocked_state)).expect("create blocking dir");
        let blocked_driver = ClaudeCodeHarnessDriver::new(
            &molten,
            &cfg,
            blocked_state.clone(),
            dir.path().to_path_buf(),
            extra_env.clone(),
        );
        let load_err = blocked_driver
            .load_session("sid-blocked", SessionOpenOptions::default())
            .await
            .expect_err("blocked state.db must error on load_session");
        assert!(load_err.to_string().contains("state db"), "err={load_err}");
        assert!(!blocked_driver.clean_saved_session("sid-blocked").await);

        let opened = blocked_driver
            .new_session(SessionOpenOptions::default())
            .await
            .expect("new_session");
        fs::write(&mode_file, "ok").expect("write ok mode");
        let updates = Arc::new(Mutex::new(Vec::<Value>::new()));
        let updates_cb = Arc::clone(&updates);
        let persist_err = prompt_with_timeout(
            &blocked_driver,
            &opened.session_id,
            vec![PromptBlock::Text {
                text: "persist failure".to_string(),
            }],
            5_000,
            Box::new(move |ev| updates_cb.lock().expect("lock updates").push(ev)),
        )
        .await
        .expect_err("persist failure must propagate");
        assert!(
            persist_err
                .to_string()
                .contains("failed to open state db to persist"),
            "err={persist_err}"
        );
        assert!(
            updates.lock().expect("lock updates").is_empty(),
            "failed persistence must not emit buffered assistant update"
        );
        assert_no_known_session_json_files(&blocked_state);

        // Seed a valid session, load it, then replace state.db with a directory to test evict failure.
        let evict_state = dir.path().join("evict-state");
        let sid = "sid-evict-fail";
        StateDb::open(&evict_state)
            .expect("open evict state")
            .insert_driver_known_session(CLAUDE_SCOPE_KEY, sid)
            .expect("seed sid");
        let evict_driver = ClaudeCodeHarnessDriver::new(
            &molten,
            &cfg,
            evict_state.clone(),
            dir.path().to_path_buf(),
            extra_env,
        );
        evict_driver
            .load_session(sid, SessionOpenOptions::default())
            .await
            .expect("load seeded sid");
        let db_path = state_db_path(&evict_state);
        fs::remove_file(&db_path).expect("remove state.db");
        let _ = fs::remove_file(evict_state.join("state.db-wal"));
        let _ = fs::remove_file(evict_state.join("state.db-shm"));
        fs::create_dir_all(&db_path).expect("block state.db with dir");
        fs::write(&mode_file, "fail_missing_stderr").expect("write fail_missing_stderr");
        let evict_err = prompt_with_timeout(
            &evict_driver,
            sid,
            vec![PromptBlock::Text {
                text: "stale".to_string(),
            }],
            5_000,
            Box::new(|_| {}),
        )
        .await
        .expect_err("missing session with broken state.db must report both errors");
        let evict_msg = evict_err.to_string();
        assert!(
            evict_msg.contains("No conversation found"),
            "err={evict_msg}"
        );
        assert!(
            evict_msg.contains("failed to evict known session"),
            "err={evict_msg}"
        );
        assert_no_known_session_json_files(&evict_state);
    }

    #[tokio::test]
    async fn known_sessions_scope_key_isolates_slot_and_cli_without_json_files() {
        assert_eq!(known_sessions_scope_key(false, None), CLAUDE_SCOPE_KEY);
        assert_eq!(
            known_sessions_scope_key(false, Some("   ")),
            CLAUDE_SCOPE_KEY
        );
        assert_eq!(known_sessions_scope_key(true, None), QODER_SCOPE_KEY);
        assert_ne!(
            known_sessions_scope_key(false, None),
            known_sessions_scope_key(true, None)
        );

        let slot_a_claude = known_sessions_scope_key(false, Some("slot-a"));
        let slot_b_claude = known_sessions_scope_key(false, Some("slot-b"));
        let slot_a_qoder = known_sessions_scope_key(true, Some("slot-a"));
        let slot_upper = known_sessions_scope_key(false, Some("SlotA"));
        let slot_lower = known_sessions_scope_key(false, Some("slota"));
        let slot_slash = known_sessions_scope_key(false, Some("a/b"));
        let slot_dash = known_sessions_scope_key(false, Some("a-b"));
        assert_eq!(slot_a_claude, "claude::slot-a");
        assert_eq!(slot_a_qoder, "qoder::slot-a");
        assert_ne!(slot_a_claude, slot_b_claude);
        assert_ne!(slot_a_claude, slot_a_qoder);
        assert_ne!(slot_upper, slot_lower);
        assert_ne!(slot_slash, slot_dash);
        assert_ne!(slot_a_claude, CLAUDE_SCOPE_KEY);
        assert_ne!(slot_a_qoder, QODER_SCOPE_KEY);

        let dir = tempfile::tempdir().expect("tempdir");
        let state_dir = dir.path().join("state");
        StateDb::open(&state_dir)
            .expect("open state db")
            .insert_driver_known_session(CLAUDE_SCOPE_KEY, "legacy-sid")
            .expect("seed legacy-sid");

        let molten = MoltenConfig::default();
        let cfg = ClaudeDriverConfig::default();
        let legacy_claude = ClaudeCodeHarnessDriver::new(
            &molten,
            &cfg,
            state_dir.clone(),
            dir.path().to_path_buf(),
            HashMap::new(),
        );
        let legacy_qoder = ClaudeCodeHarnessDriver::with_qoder(
            &molten,
            &cfg,
            state_dir.clone(),
            dir.path().to_path_buf(),
            HashMap::new(),
        );
        let named_slot = ClaudeCodeHarnessDriver::new_for_slot(
            &molten,
            &cfg,
            state_dir.clone(),
            dir.path().to_path_buf(),
            HashMap::new(),
            Some("slot-a"),
        );
        assert!(
            legacy_claude
                .load_session("legacy-sid", SessionOpenOptions::default())
                .await
                .is_ok()
        );
        assert!(
            legacy_qoder
                .load_session("legacy-sid", SessionOpenOptions::default())
                .await
                .is_err()
        );
        assert!(
            named_slot
                .load_session("legacy-sid", SessionOpenOptions::default())
                .await
                .is_err()
        );
        assert_no_known_session_json_files(&state_dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn dual_slot_interleaved_writes_restart_and_single_slot_invalidation() {
        use std::collections::BTreeSet;

        let dir = tempfile::tempdir().expect("tempdir");
        let state_dir = dir.path().join("shared-state");
        let work_dir = dir.path().join("shared-cwd");
        fs::create_dir_all(&work_dir).expect("mkdir cwd");
        let log_path = dir.path().join("interleaved.log");
        let mode_file = dir.path().join("mode");
        let script = write_mode_fake_claude_script(dir.path(), "fake-cli-dual.sh");
        let molten = MoltenConfig::default();
        let cfg = ClaudeDriverConfig {
            bin: script.to_string_lossy().into_owned(),
            ..Default::default()
        };
        let extra_env = HashMap::from([
            (
                "FAKE_CLI_LOG".to_string(),
                log_path.to_string_lossy().into_owned(),
            ),
            (
                "FAKE_CLI_MODE_FILE".to_string(),
                mode_file.to_string_lossy().into_owned(),
            ),
        ]);

        let slot_a = ClaudeCodeHarnessDriver::new_for_slot(
            &molten,
            &cfg,
            state_dir.clone(),
            work_dir.clone(),
            extra_env.clone(),
            Some("slot-a"),
        );
        let slot_b = ClaudeCodeHarnessDriver::new_for_slot(
            &molten,
            &cfg,
            state_dir.clone(),
            work_dir.clone(),
            extra_env.clone(),
            Some("slot-b"),
        );
        let shared_qoder = ClaudeCodeHarnessDriver::with_qoder_for_slot(
            &molten,
            &cfg,
            state_dir.clone(),
            work_dir.clone(),
            extra_env.clone(),
            Some("slot-a"),
        );
        assert_ne!(
            slot_a.known_sessions_scope_key,
            slot_b.known_sessions_scope_key
        );
        assert_ne!(
            slot_a.known_sessions_scope_key,
            shared_qoder.known_sessions_scope_key
        );
        assert_eq!(slot_a.cwd, work_dir);
        assert_eq!(slot_b.cwd, work_dir);
        assert_eq!(shared_qoder.cwd, work_dir);

        fs::write(&mode_file, "ok").expect("write ok mode");
        let sid_a1 = slot_a
            .new_session(SessionOpenOptions::default())
            .await
            .expect("new a1")
            .session_id;
        let sid_b1 = slot_b
            .new_session(SessionOpenOptions::default())
            .await
            .expect("new b1")
            .session_id;
        let sid_q1 = shared_qoder
            .new_session(SessionOpenOptions::default())
            .await
            .expect("new q1")
            .session_id;
        let sid_a2 = slot_a
            .new_session(SessionOpenOptions::default())
            .await
            .expect("new a2")
            .session_id;
        let sid_b2 = slot_b
            .new_session(SessionOpenOptions::default())
            .await
            .expect("new b2")
            .session_id;

        for (driver, sid) in [
            (&slot_a, &sid_a1),
            (&slot_b, &sid_b1),
            (&shared_qoder, &sid_q1),
            (&slot_a, &sid_a2),
            (&slot_b, &sid_b2),
        ] {
            let out = prompt_with_timeout(
                driver,
                sid,
                vec![PromptBlock::Text {
                    text: "init".to_string(),
                }],
                5_000,
                Box::new(|_| {}),
            )
            .await
            .expect("init prompt");
            assert_eq!(out.response, "ok");
        }

        assert_no_known_session_json_files(&state_dir);
        assert_eq!(
            load_scope_sessions(&state_dir, &slot_a.known_sessions_scope_key),
            BTreeSet::from([sid_a1.clone(), sid_a2.clone()])
        );
        assert_eq!(
            load_scope_sessions(&state_dir, &slot_b.known_sessions_scope_key),
            BTreeSet::from([sid_b1.clone(), sid_b2.clone()])
        );
        assert_eq!(
            load_scope_sessions(&state_dir, &shared_qoder.known_sessions_scope_key),
            BTreeSet::from([sid_q1.clone()])
        );

        assert!(
            slot_a
                .load_session(&sid_b1, SessionOpenOptions::default())
                .await
                .is_err()
        );
        assert!(
            slot_b
                .load_session(&sid_a1, SessionOpenOptions::default())
                .await
                .is_err()
        );
        assert!(
            shared_qoder
                .load_session(&sid_a1, SessionOpenOptions::default())
                .await
                .is_err()
        );

        let slot_a_rebuilt = ClaudeCodeHarnessDriver::new_for_slot(
            &molten,
            &cfg,
            state_dir.clone(),
            work_dir.clone(),
            extra_env.clone(),
            Some("slot-a"),
        );
        let slot_b_rebuilt = ClaudeCodeHarnessDriver::new_for_slot(
            &molten,
            &cfg,
            state_dir.clone(),
            work_dir.clone(),
            extra_env.clone(),
            Some("slot-b"),
        );
        let qoder_rebuilt = ClaudeCodeHarnessDriver::with_qoder_for_slot(
            &molten,
            &cfg,
            state_dir.clone(),
            work_dir.clone(),
            extra_env.clone(),
            Some("slot-a"),
        );
        slot_a_rebuilt
            .load_session(&sid_a1, SessionOpenOptions::default())
            .await
            .expect("slot-a rebuilt loads a1");
        slot_b_rebuilt
            .load_session(&sid_b1, SessionOpenOptions::default())
            .await
            .expect("slot-b rebuilt loads b1");
        qoder_rebuilt
            .load_session(&sid_q1, SessionOpenOptions::default())
            .await
            .expect("qoder rebuilt loads q1");

        // Invalidate slot-a via missing-session result error and clean_saved_session.
        fs::write(&mode_file, "fail_missing_result").expect("write fail_missing_result");
        let err = prompt_with_timeout(
            &slot_a_rebuilt,
            &sid_a1,
            vec![PromptBlock::Text {
                text: "stale".to_string(),
            }],
            5_000,
            Box::new(|_| {}),
        )
        .await
        .expect_err("missing session result must fail");
        assert!(err.is_session_rebuild_eligible());
        assert!(slot_a_rebuilt.clean_saved_session(&sid_a2).await);

        let slot_a_final = ClaudeCodeHarnessDriver::new_for_slot(
            &molten,
            &cfg,
            state_dir.clone(),
            work_dir.clone(),
            extra_env.clone(),
            Some("slot-a"),
        );
        let slot_b_final = ClaudeCodeHarnessDriver::new_for_slot(
            &molten,
            &cfg,
            state_dir.clone(),
            work_dir.clone(),
            extra_env.clone(),
            Some("slot-b"),
        );
        let qoder_final = ClaudeCodeHarnessDriver::with_qoder_for_slot(
            &molten,
            &cfg,
            state_dir.clone(),
            work_dir,
            extra_env,
            Some("slot-a"),
        );
        assert!(
            slot_a_final
                .load_session(&sid_a1, SessionOpenOptions::default())
                .await
                .is_err()
        );
        assert!(
            slot_a_final
                .load_session(&sid_a2, SessionOpenOptions::default())
                .await
                .is_err()
        );
        assert!(
            slot_b_final
                .load_session(&sid_b1, SessionOpenOptions::default())
                .await
                .is_ok()
        );
        assert!(
            slot_b_final
                .load_session(&sid_b2, SessionOpenOptions::default())
                .await
                .is_ok()
        );
        assert!(
            qoder_final
                .load_session(&sid_q1, SessionOpenOptions::default())
                .await
                .is_ok()
        );
        assert_no_known_session_json_files(&state_dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn state_db_exists_propagates_non_not_found_io_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        let missing_dir = dir.path().join("missing-state");
        let file_as_dir = dir.path().join("state-as-file");
        fs::write(&file_as_dir, "not a directory").expect("write blocking file");

        let molten = MoltenConfig::default();
        let cfg = ClaudeDriverConfig::default();
        let missing_driver = ClaudeCodeHarnessDriver::new(
            &molten,
            &cfg,
            missing_dir,
            dir.path().to_path_buf(),
            HashMap::new(),
        );
        assert!(!missing_driver.state_db_exists().expect("missing state dir"));

        let file_driver = ClaudeCodeHarnessDriver::new(
            &molten,
            &cfg,
            file_as_dir,
            dir.path().to_path_buf(),
            HashMap::new(),
        );
        let direct_err = file_driver
            .state_db_exists()
            .expect_err("non-directory state_dir must return IO error");
        assert!(
            matches!(
                &direct_err,
                DriverError::Rpc(msg)
                    if msg.starts_with("failed to inspect state db for known claude sessions: ")
            ),
            "unexpected err: {direct_err:?}"
        );

        let load_err = file_driver
            .load_session("sid-enotdir", SessionOpenOptions::default())
            .await
            .expect_err("load_session must propagate state_db_exists IO error");
        assert!(
            matches!(
                &load_err,
                DriverError::Rpc(msg)
                    if msg.starts_with("failed to inspect state db for known claude sessions: ")
            ),
            "unexpected err: {load_err:?}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn prompt_times_out_and_terminates_child() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state_dir = dir.path().join("timeout-state");
        let log_path = dir.path().join("timeout.log");
        let mode_file = dir.path().join("mode");
        let script = write_mode_fake_claude_script(dir.path(), "fake-cli-timeout.sh");
        fs::write(&mode_file, "sleep_timeout").expect("write sleep_timeout mode");

        let molten = MoltenConfig::default();
        let cfg = ClaudeDriverConfig {
            bin: script.to_string_lossy().into_owned(),
            ..Default::default()
        };
        let extra_env = HashMap::from([
            (
                "FAKE_CLI_LOG".to_string(),
                log_path.to_string_lossy().into_owned(),
            ),
            (
                "FAKE_CLI_MODE_FILE".to_string(),
                mode_file.to_string_lossy().into_owned(),
            ),
        ]);
        let driver = ClaudeCodeHarnessDriver::new(
            &molten,
            &cfg,
            state_dir.clone(),
            dir.path().to_path_buf(),
            extra_env,
        );
        let opened = driver
            .new_session(SessionOpenOptions::default())
            .await
            .expect("new_session");

        let result = tokio::time::timeout(
            Duration::from_secs(4),
            driver.prompt(
                &opened.session_id,
                vec![PromptBlock::Text {
                    text: "hang".to_string(),
                }],
                250,
                Box::new(|_| {}),
            ),
        )
        .await
        .expect("timeout test must finish before outer deadline");
        let err = result.expect_err("slow CLI must time out");
        assert!(
            matches!(&err, DriverError::Timeout(msg) if msg == "claude prompt timed out"),
            "unexpected err: {err:?}"
        );
        assert!(
            !state_db_path(&state_dir).exists(),
            "timed out first prompt must not persist session"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn prompt_nonzero_exit_with_assistant_text_returns_rpc_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state_dir = dir.path().join("crash-state");
        let log_path = dir.path().join("crash.log");
        let mode_file = dir.path().join("mode");
        let script = write_mode_fake_claude_script(dir.path(), "fake-cli-crash.sh");

        let molten = MoltenConfig::default();
        let cfg = ClaudeDriverConfig {
            bin: script.to_string_lossy().into_owned(),
            ..Default::default()
        };
        let extra_env = HashMap::from([
            (
                "FAKE_CLI_LOG".to_string(),
                log_path.to_string_lossy().into_owned(),
            ),
            (
                "FAKE_CLI_MODE_FILE".to_string(),
                mode_file.to_string_lossy().into_owned(),
            ),
        ]);
        let driver = ClaudeCodeHarnessDriver::new(
            &molten,
            &cfg,
            state_dir.clone(),
            dir.path().to_path_buf(),
            extra_env,
        );

        let opened_stderr = driver
            .new_session(SessionOpenOptions::default())
            .await
            .expect("new_session with stderr");
        fs::write(&mode_file, "exit_nonzero_with_text").expect("write crash mode");
        let updates = Arc::new(Mutex::new(Vec::<Value>::new()));
        let updates_cb = Arc::clone(&updates);
        let err_stderr = tokio::time::timeout(
            Duration::from_secs(5),
            driver.prompt(
                &opened_stderr.session_id,
                vec![PromptBlock::Text {
                    text: "crash".to_string(),
                }],
                5_000,
                Box::new(move |ev| updates_cb.lock().expect("lock updates").push(ev)),
            ),
        )
        .await
        .expect("crash test must finish promptly")
        .expect_err("non-zero exit with assistant text must fail");
        assert!(
            matches!(
                &err_stderr,
                DriverError::Rpc(msg)
                    if msg.contains("code 1") && msg.contains("fatal crash after assistant text")
            ),
            "unexpected err: {err_stderr:?}"
        );
        assert!(
            updates.lock().expect("lock updates").is_empty(),
            "crashed turn must not emit buffered assistant text update"
        );
        assert!(
            !state_db_path(&state_dir).exists(),
            "crashed first prompt must not persist session"
        );

        let opened_quiet = driver
            .new_session(SessionOpenOptions::default())
            .await
            .expect("new_session quiet");
        fs::write(&mode_file, "exit_nonzero_with_text_quiet").expect("write quiet crash mode");
        let err_quiet = tokio::time::timeout(
            Duration::from_secs(5),
            driver.prompt(
                &opened_quiet.session_id,
                vec![PromptBlock::Text {
                    text: "crash quiet".to_string(),
                }],
                5_000,
                Box::new(|_| {}),
            ),
        )
        .await
        .expect("quiet crash test must finish promptly")
        .expect_err("non-zero exit without stderr must still fail");
        assert!(
            matches!(&err_quiet, DriverError::Rpc(msg) if msg.contains("code 1")),
            "unexpected err: {err_quiet:?}"
        );
        assert!(
            !state_db_path(&state_dir).exists(),
            "quiet crashed first prompt must not persist session"
        );
    }

    #[cfg(unix)]
    fn write_cancel_fake_claude_script(dir: &Path, name: &str) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let path = dir.join(name);
        let tmp = dir.join(format!(".{name}.{}.tmp", Uuid::new_v4()));
        let body = r#"#!/bin/sh
LOG="${FAKE_CLI_LOG}"
MODE="ok"
if [ -n "${FAKE_CLI_MODE_FILE:-}" ] && [ -f "${FAKE_CLI_MODE_FILE}" ]; then
  MODE="$(cat "${FAKE_CLI_MODE_FILE}")"
fi
{
  printf 'ARGS:'
  for a in "$@"; do
    printf ' [%s]' "$a"
  done
  printf '\n'
} >> "$LOG"
cat >/dev/null
if [ "$MODE" = "block_until_killed" ]; then
  sleep 10 &
  CHILD_PID=$!
  if [ -n "${FAKE_CLI_PID_FILE:-}" ]; then
    printf '%s\n%s\n' "$$" "$CHILD_PID" > "${FAKE_CLI_PID_FILE}.tmp"
    mv "${FAKE_CLI_PID_FILE}.tmp" "${FAKE_CLI_PID_FILE}"
  fi
  if [ -n "${FAKE_CLI_READY_FILE:-}" ]; then
    printf 'ready\n' > "${FAKE_CLI_READY_FILE}.tmp"
    mv "${FAKE_CLI_READY_FILE}.tmp" "${FAKE_CLI_READY_FILE}"
  fi
  wait "$CHILD_PID"
  exit 0
fi
printf '%s\n' '{"type":"result","result":"ok","is_error":false}'
exit 0
"#;
        fs::write(&tmp, body).expect("write temp cancel fake claude script");
        let mut perms = fs::metadata(&tmp)
            .expect("temp script metadata")
            .permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&tmp, perms).expect("chmod temp cancel fake claude script");
        fs::rename(&tmp, &path).expect("rename cancel fake claude script");
        path
    }

    #[cfg(unix)]
    fn write_file_atomic(path: &Path, content: &str) {
        let tmp = path.with_extension(format!("{}.tmp", Uuid::new_v4()));
        fs::write(&tmp, content).expect("write temp file");
        fs::rename(&tmp, path).expect("rename temp file");
    }

    #[cfg(unix)]
    #[allow(unsafe_code)]
    fn is_process_gone(pid: i32) -> bool {
        let rc = unsafe { libc::kill(pid, 0) };
        rc != 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn pre_spawn_cancel_skips_spawn_and_subsequent_prompt_recovers() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state_dir = dir.path().join("pre-spawn-state");
        let log_path = dir.path().join("calls.log");
        let script = write_cancel_fake_claude_script(dir.path(), "fake-cli-pre-spawn.sh");

        let molten = MoltenConfig::default();
        let cfg = ClaudeDriverConfig {
            bin: script.to_string_lossy().into_owned(),
            ..Default::default()
        };
        let extra_env = HashMap::from([(
            "FAKE_CLI_LOG".to_string(),
            log_path.to_string_lossy().into_owned(),
        )]);
        let driver = ClaudeCodeHarnessDriver::new(
            &molten,
            &cfg,
            state_dir,
            dir.path().to_path_buf(),
            extra_env,
        );
        let opened = driver
            .new_session(SessionOpenOptions::default())
            .await
            .expect("new_session");

        driver.cancel(&opened.session_id);
        let cancelled = tokio::time::timeout(
            Duration::from_secs(5),
            driver.prompt(
                &opened.session_id,
                vec![PromptBlock::Text {
                    text: "should not spawn".to_string(),
                }],
                5_000,
                Box::new(|_| {}),
            ),
        )
        .await
        .expect("pre-spawn cancel must finish promptly")
        .expect("pre-spawn cancel returns Ok");
        assert_eq!(cancelled.stop_reason.as_deref(), Some("cancelled"));
        assert!(
            !log_path.exists(),
            "pre-spawn cancel must not spawn a child process"
        );

        let recovered = tokio::time::timeout(
            Duration::from_secs(5),
            driver.prompt(
                &opened.session_id,
                vec![PromptBlock::Text {
                    text: "next turn".to_string(),
                }],
                5_000,
                Box::new(|_| {}),
            ),
        )
        .await
        .expect("recovery prompt must finish promptly")
        .expect("recovery prompt must succeed");
        assert_eq!(recovered.stop_reason.as_deref(), Some("end_turn"));
        assert_eq!(recovered.response, "ok");

        let log = fs::read_to_string(&log_path).expect("read calls.log");
        let lines: Vec<&str> = log.lines().collect();
        assert_eq!(
            lines.len(),
            1,
            "expected exactly one spawned process: {log}"
        );
        assert!(
            lines[0].contains("[--session-id]") && !lines[0].contains("[--resume]"),
            "pre-spawn cancel must not mark session_started: {}",
            lines[0]
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn load_session_clears_stale_cancel_and_honors_cancel_after_load() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state_dir = dir.path().join("load-cancel-state");
        let log_path = dir.path().join("calls.log");
        let script = write_cancel_fake_claude_script(dir.path(), "fake-cli-load-cancel.sh");

        let molten = MoltenConfig::default();
        let cfg = ClaudeDriverConfig {
            bin: script.to_string_lossy().into_owned(),
            ..Default::default()
        };
        let extra_env = HashMap::from([(
            "FAKE_CLI_LOG".to_string(),
            log_path.to_string_lossy().into_owned(),
        )]);
        let driver = ClaudeCodeHarnessDriver::new(
            &molten,
            &cfg,
            state_dir,
            dir.path().to_path_buf(),
            extra_env,
        );
        let opened = driver
            .new_session(SessionOpenOptions::default())
            .await
            .expect("new_session");

        let first = tokio::time::timeout(
            Duration::from_secs(5),
            driver.prompt(
                &opened.session_id,
                vec![PromptBlock::Text {
                    text: "seed session".to_string(),
                }],
                5_000,
                Box::new(|_| {}),
            ),
        )
        .await
        .expect("seed prompt deadline")
        .expect("seed prompt ok");
        assert_eq!(first.stop_reason.as_deref(), Some("end_turn"));

        driver.cancel(&opened.session_id);
        driver
            .load_session(&opened.session_id, SessionOpenOptions::default())
            .await
            .expect("load_session clears stale cancel");
        let after_load = tokio::time::timeout(
            Duration::from_secs(5),
            driver.prompt(
                &opened.session_id,
                vec![PromptBlock::Text {
                    text: "after stale cancel cleared".to_string(),
                }],
                5_000,
                Box::new(|_| {}),
            ),
        )
        .await
        .expect("prompt after load deadline")
        .expect("prompt after load must succeed");
        assert_eq!(after_load.stop_reason.as_deref(), Some("end_turn"));
        assert_eq!(after_load.response, "ok");

        driver
            .load_session(&opened.session_id, SessionOpenOptions::default())
            .await
            .expect("reload session");
        driver.cancel(&opened.session_id);
        let cancelled = tokio::time::timeout(
            Duration::from_secs(5),
            driver.prompt(
                &opened.session_id,
                vec![PromptBlock::Text {
                    text: "cancelled after load".to_string(),
                }],
                5_000,
                Box::new(|_| {}),
            ),
        )
        .await
        .expect("post-load cancel deadline")
        .expect("post-load cancel ok");
        assert_eq!(cancelled.stop_reason.as_deref(), Some("cancelled"));

        let log_after_cancel = fs::read_to_string(&log_path).expect("read calls.log");
        assert_eq!(
            log_after_cancel.lines().count(),
            2,
            "cancel after load_session must not spawn: {log_after_cancel}"
        );

        let resumed = tokio::time::timeout(
            Duration::from_secs(5),
            driver.prompt(
                &opened.session_id,
                vec![PromptBlock::Text {
                    text: "resume after cancel".to_string(),
                }],
                5_000,
                Box::new(|_| {}),
            ),
        )
        .await
        .expect("resume prompt deadline")
        .expect("resume prompt ok");
        assert_eq!(resumed.stop_reason.as_deref(), Some("end_turn"));

        let log_final = fs::read_to_string(&log_path).expect("read final calls.log");
        let lines: Vec<&str> = log_final.lines().collect();
        assert_eq!(lines.len(), 3, "expected 3 spawned calls: {log_final}");
        assert!(lines[1].contains("[--resume]"));
        assert!(lines[2].contains("[--resume]"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn mid_turn_cancel_terminates_process_group_and_allows_resume() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state_dir = dir.path().join("mid-turn-state");
        let log_path = dir.path().join("calls.log");
        let mode_file = dir.path().join("mode");
        let ready_file = dir.path().join("ready");
        let pid_file = dir.path().join("pids");
        let script = write_cancel_fake_claude_script(dir.path(), "fake-cli-mid-turn.sh");
        write_file_atomic(&mode_file, "block_until_killed");

        let molten = MoltenConfig::default();
        let cfg = ClaudeDriverConfig {
            bin: script.to_string_lossy().into_owned(),
            ..Default::default()
        };
        let extra_env = HashMap::from([
            (
                "FAKE_CLI_LOG".to_string(),
                log_path.to_string_lossy().into_owned(),
            ),
            (
                "FAKE_CLI_MODE_FILE".to_string(),
                mode_file.to_string_lossy().into_owned(),
            ),
            (
                "FAKE_CLI_READY_FILE".to_string(),
                ready_file.to_string_lossy().into_owned(),
            ),
            (
                "FAKE_CLI_PID_FILE".to_string(),
                pid_file.to_string_lossy().into_owned(),
            ),
        ]);
        let driver = ClaudeCodeHarnessDriver::new(
            &molten,
            &cfg,
            state_dir,
            dir.path().to_path_buf(),
            extra_env,
        );
        let opened = driver
            .new_session(SessionOpenOptions::default())
            .await
            .expect("new_session");

        let task_driver = Arc::clone(&driver);
        let task_sid = opened.session_id.clone();
        let prompt_task = tokio::spawn(async move {
            task_driver
                .prompt(
                    &task_sid,
                    vec![PromptBlock::Text {
                        text: "block until cancelled".to_string(),
                    }],
                    5_000,
                    Box::new(|_| {}),
                )
                .await
        });

        let ready_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !ready_file.exists() {
            assert!(
                tokio::time::Instant::now() < ready_deadline,
                "fake CLI did not reach ready barrier"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        driver.cancel(&opened.session_id);
        let cancelled = tokio::time::timeout(Duration::from_secs(5), prompt_task)
            .await
            .expect("mid-turn cancel must finish within 5s")
            .expect("prompt task join")
            .expect("mid-turn cancel returns Ok");
        assert_eq!(cancelled.stop_reason.as_deref(), Some("cancelled"));

        let pids: Vec<i32> = fs::read_to_string(&pid_file)
            .expect("read pid_file")
            .lines()
            .filter_map(|l| l.trim().parse::<i32>().ok())
            .collect();
        assert_eq!(
            pids.len(),
            2,
            "expected shell and grandchild pids: {pids:?}"
        );
        let kill_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while !pids.iter().all(|&pid| is_process_gone(pid)) {
            assert!(
                tokio::time::Instant::now() < kill_deadline,
                "process group members still alive after cancel: {pids:?}"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        write_file_atomic(&mode_file, "ok");
        let resumed = tokio::time::timeout(
            Duration::from_secs(5),
            driver.prompt(
                &opened.session_id,
                vec![PromptBlock::Text {
                    text: "follow-up after cancel".to_string(),
                }],
                5_000,
                Box::new(|_| {}),
            ),
        )
        .await
        .expect("follow-up prompt deadline")
        .expect("follow-up prompt must succeed");
        assert_eq!(resumed.stop_reason.as_deref(), Some("end_turn"));
        assert_eq!(resumed.response, "ok");

        let log = fs::read_to_string(&log_path).expect("read calls.log");
        let lines: Vec<&str> = log.lines().collect();
        assert_eq!(lines.len(), 2, "expected 2 spawned calls: {log}");
        assert!(lines[0].contains("[--session-id]"));
        assert!(lines[1].contains("[--resume]"));
    }

    #[cfg(unix)]
    struct ProcessGroupGuard(Option<u32>);

    #[cfg(unix)]
    impl Drop for ProcessGroupGuard {
        fn drop(&mut self) {
            if let Some(pid) = self.0.take() {
                crate::proc_group::signal_group_or_pid(pid, libc::SIGKILL);
            }
        }
    }

    #[tokio::test]
    async fn spawn_error_returns_spawn_err_when_cancel_state_clean_or_poisoned() {
        let dir = tempfile::tempdir().expect("tempdir");
        let missing_bin = dir.path().join("missing-claude-bin");
        let molten = MoltenConfig::default();
        let cfg = ClaudeDriverConfig {
            bin: missing_bin.to_string_lossy().into_owned(),
            ..Default::default()
        };
        let driver = ClaudeCodeHarnessDriver::new(
            &molten,
            &cfg,
            dir.path().join("spawn-err-state"),
            dir.path().to_path_buf(),
            HashMap::new(),
        );
        let opened = driver
            .new_session(SessionOpenOptions::default())
            .await
            .expect("new_session");

        let clean_err = tokio::time::timeout(
            Duration::from_secs(3),
            driver.prompt(
                &opened.session_id,
                vec![PromptBlock::Text {
                    text: "clean spawn error".to_string(),
                }],
                3_000,
                Box::new(|_| {}),
            ),
        )
        .await
        .expect("clean spawn error deadline")
        .expect_err("missing binary must return Spawn error");
        assert!(
            matches!(&clean_err, DriverError::Spawn(msg) if msg.contains("failed to spawn")),
            "unexpected clean error: {clean_err:?}"
        );
        assert!(
            driver
                .cancel_state
                .lock()
                .expect("lock cancel_state")
                .active_turns
                .is_empty()
        );

        let driver_poison = Arc::clone(&driver);
        let _ = std::thread::spawn(move || {
            let _guard = driver_poison
                .cancel_state
                .lock()
                .expect("lock cancel_state to poison");
            panic!("intentional cancel_state poison");
        })
        .join();
        assert!(driver.cancel_state.is_poisoned());

        let poisoned_err = tokio::time::timeout(
            Duration::from_secs(3),
            driver.prompt(
                &opened.session_id,
                vec![PromptBlock::Text {
                    text: "poisoned spawn error".to_string(),
                }],
                3_000,
                Box::new(|_| {}),
            ),
        )
        .await
        .expect("poisoned spawn error deadline")
        .expect_err("poisoned cancel_state must still propagate Spawn error");
        assert!(
            matches!(&poisoned_err, DriverError::Spawn(msg) if msg.contains("failed to spawn")),
            "unexpected poisoned error: {poisoned_err:?}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cancel_during_spawn_aborts_before_stdin_write_and_marks_started() {
        use std::os::unix::fs::PermissionsExt;
        use std::sync::atomic::{AtomicBool, Ordering};

        let dir = tempfile::tempdir().expect("tempdir");
        let script = dir.path().join("fake-cli-spawn-cancel.sh");
        let tmp = dir
            .path()
            .join(format!(".fake-cli-spawn-cancel.{}.tmp", Uuid::new_v4()));
        fs::write(
            &tmp,
            "#!/bin/sh\ncat > \"$FAKE_CLI_STDIN\"\nprintf '%s\\n' '{\"type\":\"result\",\"result\":\"ok\",\"is_error\":false}'\n",
        )
        .expect("write spawn-cancel script");
        let mut perms = fs::metadata(&tmp).expect("script metadata").permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&tmp, perms).expect("chmod spawn-cancel script");
        fs::rename(&tmp, &script).expect("rename spawn-cancel script");

        let molten = MoltenConfig::default();
        let cfg = ClaudeDriverConfig {
            bin: script.to_string_lossy().into_owned(),
            ..Default::default()
        };

        let mut hit_during_spawn = false;
        for attempt in 0..20 {
            let state_dir = dir.path().join(format!("during-spawn-state-{attempt}"));
            let stdin_path = dir.path().join(format!("stdin-{attempt}.txt"));
            let extra_env = HashMap::from([(
                "FAKE_CLI_STDIN".to_string(),
                stdin_path.to_string_lossy().into_owned(),
            )]);
            let driver = ClaudeCodeHarnessDriver::new(
                &molten,
                &cfg,
                state_dir.clone(),
                dir.path().to_path_buf(),
                extra_env,
            );
            let opened = driver
                .new_session(SessionOpenOptions::default())
                .await
                .expect("new_session");

            let stop = Arc::new(AtomicBool::new(false));
            let inserted = Arc::new(AtomicBool::new(false));
            let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel::<()>(1);
            let stop_w = Arc::clone(&stop);
            let inserted_w = Arc::clone(&inserted);
            let driver_w = Arc::clone(&driver);
            let sid_w = opened.session_id.clone();
            let watcher = std::thread::spawn(move || {
                let _ = ready_tx.send(());
                while !stop_w.load(Ordering::Acquire) {
                    let hit = driver_w
                        .cancel_state
                        .lock()
                        .map(|mut cs| {
                            if cs.active_turns.get(&sid_w) == Some(&None) {
                                cs.cancelled.insert(sid_w.clone());
                                true
                            } else {
                                false
                            }
                        })
                        .unwrap_or(false);
                    if hit {
                        inserted_w.store(true, Ordering::Release);
                        break;
                    }
                    std::thread::yield_now();
                }
            });
            ready_rx.recv().expect("watcher ready");

            let outcome = tokio::time::timeout(
                Duration::from_secs(3),
                driver.prompt(
                    &opened.session_id,
                    vec![PromptBlock::Text {
                        text: "during-spawn".to_string(),
                    }],
                    3_000,
                    Box::new(|_| {}),
                ),
            )
            .await
            .expect("cancel during spawn deadline")
            .expect("cancel during spawn must return Ok");
            stop.store(true, Ordering::Release);
            watcher.join().expect("join watcher");

            if !inserted.load(Ordering::Acquire) {
                // Scheduling may miss the short pre-pid window on a busy host; retry.
                continue;
            }

            assert_eq!(
                outcome.stop_reason.as_deref(),
                Some("cancelled"),
                "attempt {attempt}: cancel during spawn must return cancelled"
            );
            let cs = driver.cancel_state.lock().expect("lock cancel_state");
            assert!(!cs.active_turns.contains_key(&opened.session_id));
            assert!(!cs.cancelled.contains(&opened.session_id));
            drop(cs);
            assert!(
                !state_db_path(&state_dir).exists(),
                "cancelled prompt must not persist known session"
            );

            let stdin_body = fs::read_to_string(&stdin_path).unwrap_or_default();
            assert!(
                !stdin_body.contains("during-spawn"),
                "attempt {attempt}: cancel during spawn must abort before stdin write"
            );
            let started = driver
                .sessions
                .lock()
                .expect("lock sessions")
                .get(&opened.session_id)
                .is_some_and(|st| st.session_started);
            assert!(started, "spawned turn must mark session_started");
            hit_during_spawn = true;
            break;
        }
        assert!(
            hit_during_spawn,
            "did not observe cancelled_during_spawn window within 20 attempts"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn timeout_with_pending_cancel_terminates_and_reaps_child() {
        use std::os::unix::fs::PermissionsExt;
        use std::sync::atomic::{AtomicBool, Ordering};

        let dir = tempfile::tempdir().expect("tempdir");
        let script = dir.path().join("fake-cli-timeout-cancel.sh");
        let tmp = dir
            .path()
            .join(format!(".fake-cli-timeout-cancel.{}.tmp", Uuid::new_v4()));
        fs::write(&tmp, "#!/bin/sh\nexec sleep 5\n").expect("write timeout-cancel script");
        let mut perms = fs::metadata(&tmp).expect("script metadata").permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&tmp, perms).expect("chmod timeout-cancel script");
        fs::rename(&tmp, &script).expect("rename timeout-cancel script");

        let molten = MoltenConfig::default();
        let cfg = ClaudeDriverConfig {
            bin: script.to_string_lossy().into_owned(),
            ..Default::default()
        };
        let driver = ClaudeCodeHarnessDriver::new(
            &molten,
            &cfg,
            dir.path().join("timeout-cancel-state"),
            dir.path().to_path_buf(),
            HashMap::new(),
        );
        let opened = driver
            .new_session(SessionOpenOptions::default())
            .await
            .expect("new_session");

        let stop = Arc::new(AtomicBool::new(false));
        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let stop_w = Arc::clone(&stop);
        let driver_w = Arc::clone(&driver);
        let sid_w = opened.session_id.clone();
        let watcher = std::thread::spawn(move || {
            let _ = ready_tx.send(());
            while !stop_w.load(Ordering::Acquire) {
                let found_pid = driver_w.cancel_state.lock().ok().and_then(|mut cs| {
                    match cs.active_turns.get(&sid_w).copied() {
                        Some(Some(pid)) => {
                            cs.cancelled.insert(sid_w.clone());
                            Some(pid)
                        }
                        _ => None,
                    }
                });
                if let Some(pid) = found_pid {
                    return Some(pid);
                }
                std::thread::yield_now();
            }
            None
        });
        ready_rx.recv().expect("watcher ready");

        let outcome = tokio::time::timeout(
            Duration::from_secs(3),
            driver.prompt(
                &opened.session_id,
                vec![PromptBlock::Text {
                    text: "timeout with cancel".to_string(),
                }],
                80,
                Box::new(|_| {}),
            ),
        )
        .await
        .expect("timeout-with-cancel deadline")
        .expect("timeout-with-cancel must return cancelled Ok");
        stop.store(true, Ordering::Release);
        let pid = watcher
            .join()
            .expect("join watcher")
            .expect("watcher must observe active child pid");
        let mut guard = ProcessGroupGuard(Some(pid));

        assert_eq!(outcome.stop_reason.as_deref(), Some("cancelled"));
        assert!(
            is_process_gone(pid as i32),
            "child pid {pid} must be reaped before prompt returns"
        );
        guard.0 = None;
        let cs = driver.cancel_state.lock().expect("lock cancel_state");
        assert!(!cs.active_turns.contains_key(&opened.session_id));
        assert!(!cs.cancelled.contains(&opened.session_id));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn shutdown_terminates_active_turn_process_group() {
        let dir = tempfile::tempdir().expect("tempdir");
        let log_path = dir.path().join("calls.log");
        let mode_file = dir.path().join("mode");
        let ready_file = dir.path().join("ready");
        let pid_file = dir.path().join("pids");
        let script = write_cancel_fake_claude_script(dir.path(), "fake-cli-shutdown.sh");
        write_file_atomic(&mode_file, "block_until_killed");

        let molten = MoltenConfig::default();
        let cfg = ClaudeDriverConfig {
            bin: script.to_string_lossy().into_owned(),
            ..Default::default()
        };
        let extra_env = HashMap::from([
            (
                "FAKE_CLI_LOG".to_string(),
                log_path.to_string_lossy().into_owned(),
            ),
            (
                "FAKE_CLI_MODE_FILE".to_string(),
                mode_file.to_string_lossy().into_owned(),
            ),
            (
                "FAKE_CLI_READY_FILE".to_string(),
                ready_file.to_string_lossy().into_owned(),
            ),
            (
                "FAKE_CLI_PID_FILE".to_string(),
                pid_file.to_string_lossy().into_owned(),
            ),
        ]);
        let driver = ClaudeCodeHarnessDriver::new(
            &molten,
            &cfg,
            dir.path().join("shutdown-state"),
            dir.path().to_path_buf(),
            extra_env,
        );
        let opened = driver
            .new_session(SessionOpenOptions::default())
            .await
            .expect("new_session");

        let task_driver = Arc::clone(&driver);
        let task_sid = opened.session_id.clone();
        let prompt_task = tokio::spawn(async move {
            task_driver
                .prompt(
                    &task_sid,
                    vec![PromptBlock::Text {
                        text: "block until shutdown".to_string(),
                    }],
                    2_500,
                    Box::new(|_| {}),
                )
                .await
        });

        let ready_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while !ready_file.exists() {
            assert!(
                tokio::time::Instant::now() < ready_deadline,
                "fake CLI did not reach ready barrier"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let pids: Vec<i32> = fs::read_to_string(&pid_file)
            .expect("read pid_file")
            .lines()
            .filter_map(|l| l.trim().parse::<i32>().ok())
            .collect();
        assert_eq!(
            pids.len(),
            2,
            "expected shell and grandchild pids: {pids:?}"
        );
        let mut guard = ProcessGroupGuard(Some(pids[0] as u32));

        tokio::time::timeout(Duration::from_secs(3), driver.shutdown())
            .await
            .expect("shutdown deadline");

        let kill_deadline = tokio::time::Instant::now() + Duration::from_millis(500);
        while !pids.iter().all(|&pid| is_process_gone(pid)) {
            assert!(
                tokio::time::Instant::now() < kill_deadline,
                "process group members still alive after shutdown: {pids:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        guard.0 = None;
        assert!(
            driver
                .cancel_state
                .lock()
                .expect("lock cancel_state")
                .active_turns
                .is_empty()
        );
        assert!(driver.sessions.lock().expect("lock sessions").is_empty());
        let _ = tokio::time::timeout(Duration::from_secs(1), prompt_task).await;
    }
}
