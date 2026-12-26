use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use molten_core::config::{CapabilitySnapshot, CodexDriverConfig, MoltenConfig, UpstreamKind};
use molten_core::history::PromptBlock;
use molten_core::store::{ensure_dir_0700, write_json_atomic};
use molten_core::translate::{ModelEntry, UpstreamUsage, strip_effort_suffix};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use uuid::Uuid;

use crate::acp::NON_INTERACTIVE_ENV;
use crate::proc_group::{configure_process_group, terminate_process_group};
use crate::{
    DriverError, OpenedSession, PromptOutcome, ReasoningDriver, SessionOpenOptions, UpdateCallback,
};

const KNOWN_THREADS_FILE_NAME: &str = "codex-known-sessions.json";
const KNOWN_THREADS_VERSION: u32 = 1;
const DEFAULT_MCP_TOOL_TIMEOUT_SEC: u64 = 3600;
const STDERR_TAIL_MAX_CHARS: usize = 4000;
const QUOTA_RPC_TIMEOUT_SECS: u64 = 30;

// Values are TOML literals. Struct-valued tables (update_plan, experimental_request_user_input)
// only accept overrides on their boolean `.enabled` field, and web_search is a top-level enum.
const NATIVE_TOOL_LOCKDOWN: &[&str] = &[
    "approval_policy=\"never\"",
    "sandbox_mode=\"read-only\"",
    "web_search=\"disabled\"",
    "features.shell_tool=false",
    "features.unified_exec=false",
    "features.view_image=false",
    "features.code_mode=false",
    "features.multi_agent=false",
    "features.multi_agent_v2=false",
    "features.goals=false",
    "features.default_mode_request_user_input=false",
    "features.apply_patch_freeform=false",
    "tools.update_plan.enabled=false",
    "tools.experimental_request_user_input.enabled=false",
];

#[derive(Debug, Clone)]
struct CodexSessionState {
    model_id: String,
    mcp_servers: Vec<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct KnownThreadsFile {
    version: u32,
    threads: BTreeMap<String, String>,
}

pub struct CodexHarnessDriver {
    cfg: CodexDriverConfig,
    state_dir: PathBuf,
    cwd: PathBuf,
    extra_env: HashMap<String, String>,
    capabilities: Mutex<CapabilitySnapshot>,
    sessions: Mutex<HashMap<String, CodexSessionState>>,
    thread_ids: Mutex<HashMap<String, String>>,
    active_pids: Mutex<HashMap<String, u32>>,
    cancelled: Mutex<HashSet<String>>,
}

fn load_known_threads(path: &Path) -> HashMap<String, String> {
    let Ok(bytes) = fs::read(path) else {
        return HashMap::new();
    };
    let Ok(parsed) = serde_json::from_slice::<KnownThreadsFile>(&bytes) else {
        return HashMap::new();
    };
    if parsed.version != KNOWN_THREADS_VERSION {
        return HashMap::new();
    }
    parsed
        .threads
        .into_iter()
        .filter(|(k, v)| !k.trim().is_empty() && !v.trim().is_empty())
        .collect()
}

fn persist_known_threads(
    state_dir: &Path,
    threads: &HashMap<String, String>,
) -> std::io::Result<()> {
    ensure_dir_0700(state_dir)?;
    let payload = KnownThreadsFile {
        version: KNOWN_THREADS_VERSION,
        threads: threads
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect::<BTreeMap<_, _>>(),
    };
    write_json_atomic(&state_dir.join(KNOWN_THREADS_FILE_NAME), &payload)
}

fn toml_basic_string(s: &str) -> String {
    serde_json::to_string(s).unwrap_or_else(|_| "\"\"".to_string())
}

fn toml_key_segment(seg: &str) -> String {
    if !seg.is_empty()
        && seg
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        seg.to_string()
    } else {
        toml_basic_string(seg)
    }
}

fn toml_string_array(items: &[String]) -> String {
    let inner = items
        .iter()
        .map(|s| toml_basic_string(s))
        .collect::<Vec<_>>()
        .join(", ");
    format!("[{inner}]")
}

fn normalize_codex_effort(raw: &str) -> String {
    match raw.trim().to_ascii_lowercase().as_str() {
        "" | "off" => String::new(),
        "none" => "none".to_string(),
        "minimal" => "minimal".to_string(),
        "low" => "low".to_string(),
        "medium" => "medium".to_string(),
        "high" => "high".to_string(),
        "xhigh" | "max" => "xhigh".to_string(),
        _ => String::new(),
    }
}

fn resolve_model_and_effort(
    raw_model: &str,
    configured_models: &[String],
    default_effort: &str,
) -> (String, String) {
    let trimmed = raw_model.trim();
    let tail = trimmed.rsplit('/').next().unwrap_or(trimmed).trim();
    if tail.is_empty() {
        return (String::new(), normalize_codex_effort(default_effort));
    }
    if let Some((base, at_effort)) = tail.split_once('@') {
        let norm = normalize_codex_effort(at_effort);
        if !base.trim().is_empty() && !norm.is_empty() {
            return (base.trim().to_string(), norm);
        }
    }
    let configured_exact = configured_models.iter().any(|m| m.trim() == tail);
    if !configured_exact {
        let (base, suffix) = strip_effort_suffix(tail);
        if let Some(suf) = suffix {
            let norm = normalize_codex_effort(suf);
            if !base.is_empty() && !norm.is_empty() {
                return (base.to_string(), norm);
            }
        }
    }
    let effort = normalize_codex_effort(default_effort);
    (tail.to_string(), effort)
}

fn is_missing_session_error(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("no rollout found")
        || lower.contains("rollout not found")
        || lower.contains("thread not found")
        || lower.contains("session not found")
        || lower.contains("no such session")
        || lower.contains("no such thread")
        || lower.contains("failed to find thread")
}

fn classify_turn_error(msg: String) -> DriverError {
    let lower = msg.to_ascii_lowercase();
    let status = if lower.contains("401")
        || lower.contains("unauthorized")
        || lower.contains("not logged in")
        || lower.contains("missing bearer")
        || lower.contains("invalid api key")
        || lower.contains("authentication failed")
    {
        Some(401)
    } else if lower.contains("403") || lower.contains("terms of service") {
        Some(403)
    } else if lower.contains("429")
        || lower.contains("rate limit")
        || lower.contains("usage limit")
        || lower.contains("quota")
        || lower.contains("too many requests")
    {
        Some(429)
    } else {
        None
    };
    match status {
        Some(status) => DriverError::UpstreamHttp {
            status,
            message: msg,
            retry_after_ms: None,
        },
        None => DriverError::Rpc(msg),
    }
}

fn tail_chars(s: &str, max_chars: usize) -> String {
    let count = s.chars().count();
    if count <= max_chars {
        return s.to_string();
    }
    s.chars().skip(count - max_chars).collect()
}

impl CodexHarnessDriver {
    pub fn new(
        molten_cfg: &MoltenConfig,
        codex_cfg: &CodexDriverConfig,
        state_dir: PathBuf,
        cwd: PathBuf,
        extra_env: HashMap<String, String>,
    ) -> Arc<Self> {
        let thread_ids = load_known_threads(&state_dir.join(KNOWN_THREADS_FILE_NAME));
        Arc::new(Self {
            cfg: codex_cfg.clone(),
            state_dir,
            cwd,
            extra_env,
            capabilities: Mutex::new(molten_cfg.codex_capabilities()),
            sessions: Mutex::new(HashMap::new()),
            thread_ids: Mutex::new(thread_ids),
            active_pids: Mutex::new(HashMap::new()),
            cancelled: Mutex::new(HashSet::new()),
        })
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

    fn default_model_id(&self) -> String {
        self.cfg
            .models
            .first()
            .map(|s| s.trim().to_string())
            .unwrap_or_default()
    }

    fn known_thread_id(&self, session_id: &str) -> Option<String> {
        self.thread_ids
            .lock()
            .ok()
            .and_then(|m| m.get(session_id).cloned())
    }

    fn record_thread_id(&self, session_id: &str, thread_id: &str) {
        if session_id.trim().is_empty() || thread_id.trim().is_empty() {
            return;
        }
        if let Ok(mut m) = self.thread_ids.lock()
            && m.get(session_id).map(String::as_str) != Some(thread_id)
        {
            m.insert(session_id.to_string(), thread_id.to_string());
            let _ = persist_known_threads(&self.state_dir, &m);
        }
    }

    fn forget_thread_id(&self, session_id: &str) {
        if let Ok(mut m) = self.thread_ids.lock()
            && m.remove(session_id).is_some()
        {
            let _ = persist_known_threads(&self.state_dir, &m);
        }
    }

    fn mcp_override_pairs(&self, session_id: &str, servers: &[Value]) -> Vec<String> {
        let timeout_sec = if self.cfg.mcp_tool_timeout_sec > 0 {
            self.cfg.mcp_tool_timeout_sec
        } else {
            DEFAULT_MCP_TOOL_TIMEOUT_SEC
        };
        let mut out = Vec::new();
        for srv in servers {
            let Some(name) = srv
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            let prefix = format!("mcp_servers.{}", toml_key_segment(name));
            let command = srv
                .get("command")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            if !command.is_empty() {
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
                out.push(format!("{prefix}.command={}", toml_basic_string(command)));
                out.push(format!("{prefix}.args={}", toml_string_array(&args)));
                if let Some(env_arr) = srv.get("env").and_then(Value::as_array)
                    && !env_arr.is_empty()
                {
                    let mut pairs = Vec::new();
                    for entry in env_arr {
                        if let (Some(k), Some(v)) = (
                            entry.get("name").and_then(Value::as_str),
                            entry.get("value").and_then(Value::as_str),
                        ) && !k.is_empty()
                        {
                            pairs.push(format!(
                                "{} = {}",
                                toml_key_segment(k),
                                toml_basic_string(v)
                            ));
                        }
                    }
                    if !pairs.is_empty() {
                        out.push(format!("{prefix}.env={{ {} }}", pairs.join(", ")));
                    }
                }
            } else if let Some(url) = srv
                .get("url")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                out.push(format!("{prefix}.url={}", toml_basic_string(url)));
            } else {
                continue;
            }
            out.push(format!("{prefix}.enabled=true"));
            out.push(format!("{prefix}.default_tools_approval_mode=\"approve\""));
            out.push(format!("{prefix}.tool_timeout_sec={timeout_sec}"));
        }
        out
    }

    fn prompt_args(&self, session_id: &str, sess: &CodexSessionState) -> Vec<String> {
        let mut args: Vec<String> = vec![
            "exec".to_string(),
            "--ignore-user-config".to_string(),
            "--skip-git-repo-check".to_string(),
            "--json".to_string(),
        ];
        if self.cfg.disable_native_tools {
            args.push("--strict-config".to_string());
        }
        args.extend(self.cfg.args.iter().cloned());
        if self.cfg.disable_native_tools {
            for kv in NATIVE_TOOL_LOCKDOWN {
                args.push("-c".to_string());
                args.push((*kv).to_string());
            }
        }
        for kv in self.mcp_override_pairs(session_id, &sess.mcp_servers) {
            args.push("-c".to_string());
            args.push(kv);
        }
        let (model, effort) =
            resolve_model_and_effort(&sess.model_id, &self.cfg.models, &self.cfg.effort);
        if !model.is_empty() {
            args.push("-m".to_string());
            args.push(model);
        }
        if !effort.is_empty() {
            args.push("-c".to_string());
            args.push(format!(
                "model_reasoning_effort={}",
                toml_basic_string(&effort)
            ));
        }
        if let Some(tid) = self.known_thread_id(session_id) {
            args.push("resume".to_string());
            args.push(tid);
            args.push("--all".to_string());
        }
        args.push("--".to_string());
        args.push("-".to_string());
        args
    }
}

async fn write_rpc_line(
    stdin: &mut tokio::process::ChildStdin,
    msg: &Value,
) -> Result<(), DriverError> {
    let mut bytes = serde_json::to_vec(msg)
        .map_err(|e| DriverError::Rpc(format!("encode app-server request failed: {e}")))?;
    bytes.push(b'\n');
    stdin
        .write_all(&bytes)
        .await
        .map_err(|e| DriverError::Rpc(format!("write codex app-server stdin failed: {e}")))?;
    stdin
        .flush()
        .await
        .map_err(|e| DriverError::Rpc(format!("flush codex app-server stdin failed: {e}")))
}

async fn read_rpc_response(
    lines: &mut tokio::io::Lines<BufReader<tokio::process::ChildStdout>>,
    id: u64,
    stderr_tail: &Mutex<String>,
) -> Result<Value, DriverError> {
    while let Some(line) = lines
        .next_line()
        .await
        .map_err(|e| DriverError::Rpc(format!("read codex app-server stdout failed: {e}")))?
    {
        if line.trim().is_empty() {
            continue;
        }
        let Ok(v) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        if v.get("id").and_then(Value::as_u64) != Some(id) {
            continue;
        }
        if let Some(err) = v.get("error").filter(|e| !e.is_null()) {
            let msg = err
                .get("message")
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| err.to_string());
            return Err(DriverError::Rpc(format!(
                "codex app-server rpc error: {msg}"
            )));
        }
        return Ok(v);
    }
    let tail = stderr_tail
        .lock()
        .map(|g| tail_chars(g.trim(), STDERR_TAIL_MAX_CHARS))
        .unwrap_or_default();
    Err(DriverError::Rpc(if tail.is_empty() {
        format!("codex app-server closed stdout before id {id} response")
    } else {
        format!("codex app-server closed stdout before id {id} response: {tail}")
    }))
}

async fn run_quota_rpc(
    mut stdin: tokio::process::ChildStdin,
    stdout: tokio::process::ChildStdout,
    stderr_tail: &Mutex<String>,
) -> Result<Value, DriverError> {
    let mut lines = BufReader::new(stdout).lines();
    write_rpc_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "clientInfo": { "name": "molten", "version": env!("CARGO_PKG_VERSION") }
            }
        }),
    )
    .await?;
    read_rpc_response(&mut lines, 1, stderr_tail).await?;
    write_rpc_line(
        &mut stdin,
        &json!({ "jsonrpc": "2.0", "method": "initialized", "params": {} }),
    )
    .await?;
    write_rpc_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "account/rateLimits/read",
            "params": {}
        }),
    )
    .await?;
    let resp = read_rpc_response(&mut lines, 2, stderr_tail).await?;
    resp.get("result")
        .cloned()
        .ok_or_else(|| DriverError::Rpc("account/rateLimits/read returned no result".to_string()))
}

#[async_trait]
impl ReasoningDriver for Arc<CodexHarnessDriver> {
    fn kind(&self) -> UpstreamKind {
        UpstreamKind::Codex
    }

    fn display_name(&self) -> &'static str {
        "codex"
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

    async fn query_quota(&self) -> Result<Value, DriverError> {
        let mut cmd = Command::new(&self.cfg.bin);
        cmd.arg("app-server")
            .current_dir(&self.cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for &(k, v) in NON_INTERACTIVE_ENV {
            cmd.env(k, v);
        }
        for (k, v) in &self.cfg.env {
            cmd.env(k, v);
        }
        for (k, v) in &self.extra_env {
            cmd.env(k, v);
        }
        if let Some(home) = self
            .cfg
            .codex_home
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            cmd.env("CODEX_HOME", home);
        }
        configure_process_group(&mut cmd);

        let mut child = cmd.spawn().map_err(|e| {
            DriverError::Spawn(format!("failed to spawn {} app-server: {e}", self.cfg.bin))
        })?;
        let pid = child.id().unwrap_or(0);
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| DriverError::Spawn("missing codex app-server stdin".to_string()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| DriverError::Spawn("missing codex app-server stdout".to_string()))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| DriverError::Spawn("missing codex app-server stderr".to_string()))?;

        let stderr_tail = Arc::new(Mutex::new(String::new()));
        let stderr_task = {
            let tail = stderr_tail.clone();
            tokio::spawn(async move {
                let mut reader = BufReader::new(stderr);
                let mut line = String::new();
                loop {
                    line.clear();
                    match tokio::io::AsyncBufReadExt::read_line(&mut reader, &mut line).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {
                            if let Ok(mut g) = tail.lock() {
                                g.push_str(&line);
                                if g.chars().count() > STDERR_TAIL_MAX_CHARS {
                                    *g = tail_chars(&g, STDERR_TAIL_MAX_CHARS);
                                }
                            }
                        }
                    }
                }
            })
        };

        let timed = tokio::time::timeout(
            Duration::from_secs(QUOTA_RPC_TIMEOUT_SECS),
            run_quota_rpc(stdin, stdout, &stderr_tail),
        )
        .await;

        terminate_process_group(pid, 100).await;
        let _ = child.wait().await;
        let _ = stderr_task.await;

        match timed {
            Ok(res) => res,
            Err(_) => {
                let tail = stderr_tail
                    .lock()
                    .map(|g| tail_chars(g.trim(), STDERR_TAIL_MAX_CHARS))
                    .unwrap_or_default();
                Err(DriverError::Timeout(if tail.is_empty() {
                    "codex app-server quota query timed out".to_string()
                } else {
                    format!("codex app-server quota query timed out: {tail}")
                }))
            }
        }
    }

    async fn new_session(&self, opts: SessionOpenOptions) -> Result<OpenedSession, DriverError> {
        let session_id = Uuid::new_v4().to_string();
        let model_id = self.default_model_id();
        if let Ok(mut g) = self.sessions.lock() {
            g.insert(
                session_id.clone(),
                CodexSessionState {
                    model_id,
                    mcp_servers: opts.mcp_servers,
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
        if self.known_thread_id(session_id).is_none() {
            return Err(DriverError::Rpc(format!(
                "codex session {session_id} has no persisted thread to load"
            )));
        }
        let default_model = self.default_model_id();
        if let Ok(mut g) = self.sessions.lock() {
            let prev_model = g.get(session_id).map(|s| s.model_id.clone());
            g.insert(
                session_id.to_string(),
                CodexSessionState {
                    model_id: prev_model.unwrap_or(default_model),
                    mcp_servers: opts.mcp_servers,
                },
            );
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
            .ok_or_else(|| DriverError::Rpc(format!("unknown codex session {session_id}")))?;
        let resume_tid = self.known_thread_id(session_id);

        if let Ok(mut c) = self.cancelled.lock() {
            c.remove(session_id);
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
        let mut full_prompt = prompt_parts.join("\n\n");
        if full_prompt.trim().is_empty() {
            full_prompt = "Continue.".to_string();
        }

        let args = self.prompt_args(session_id, &sess);
        let mut cmd = Command::new(&self.cfg.bin);
        cmd.args(&args)
            .current_dir(&self.cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for &(k, v) in NON_INTERACTIVE_ENV {
            cmd.env(k, v);
        }
        for (k, v) in &self.cfg.env {
            cmd.env(k, v);
        }
        for (k, v) in &self.extra_env {
            cmd.env(k, v);
        }
        if let Some(home) = self
            .cfg
            .codex_home
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            cmd.env("CODEX_HOME", home);
        }
        configure_process_group(&mut cmd);

        let mut child = cmd
            .spawn()
            .map_err(|e| DriverError::Spawn(format!("failed to spawn {}: {e}", self.cfg.bin)))?;
        let pid = child.id().unwrap_or(0);
        if let Ok(mut active) = self.active_pids.lock() {
            active.insert(session_id.to_string(), pid);
        }

        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(full_prompt.as_bytes()).await;
            let _ = stdin.flush().await;
            drop(stdin);
        }

        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| DriverError::Spawn("missing codex stdout".to_string()))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| DriverError::Spawn("missing codex stderr".to_string()))?;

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
            let mut final_text = String::new();
            let mut usage_out: Option<UpstreamUsage> = None;
            let mut turn_completed = false;
            let mut turn_failed_msg: Option<String> = None;
            let mut last_stream_error: Option<String> = None;

            while let Ok(Some(raw)) = lines.next_line().await {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let Ok(ev) = serde_json::from_str::<Value>(trimmed) else {
                    continue;
                };
                match ev.get("type").and_then(Value::as_str).unwrap_or("") {
                    "thread.started" => {
                        if let Some(tid) = ev
                            .get("thread_id")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                        {
                            self.record_thread_id(session_id, tid);
                        }
                    }
                    "item.completed" => {
                        let Some(item) = ev.get("item") else { continue };
                        match item.get("type").and_then(Value::as_str).unwrap_or("") {
                            "agent_message" => {
                                if let Some(text) = item
                                    .get("text")
                                    .and_then(Value::as_str)
                                    .filter(|t| !t.is_empty())
                                {
                                    let chunk = if final_text.is_empty() {
                                        text.to_string()
                                    } else {
                                        format!("\n\n{text}")
                                    };
                                    final_text.push_str(&chunk);
                                    on_update(json!({
                                        "sessionUpdate": "agent_message_chunk",
                                        "content": { "text": chunk }
                                    }));
                                }
                            }
                            "reasoning" => {
                                if let Some(t) = item
                                    .get("text")
                                    .and_then(Value::as_str)
                                    .filter(|t| !t.is_empty())
                                {
                                    on_update(json!({
                                        "sessionUpdate": "agent_thought_chunk",
                                        "content": { "text": t }
                                    }));
                                }
                            }
                            _ => {}
                        }
                    }
                    "turn.completed" => {
                        turn_completed = true;
                        if let Some(u) = ev.get("usage") {
                            let total_in =
                                u.get("input_tokens").and_then(Value::as_u64).unwrap_or(0);
                            let cached = u
                                .get("cached_input_tokens")
                                .and_then(Value::as_u64)
                                .unwrap_or(0)
                                .min(total_in);
                            let out = u.get("output_tokens").and_then(Value::as_u64).unwrap_or(0);
                            let thought = u
                                .get("reasoning_output_tokens")
                                .and_then(Value::as_u64)
                                .unwrap_or(0);
                            usage_out = Some(UpstreamUsage {
                                input_tokens: total_in - cached,
                                cached_read_tokens: cached,
                                output_tokens: out,
                                thought_tokens: thought,
                                total_tokens: Some(total_in + out),
                            });
                        }
                    }
                    "turn.failed" => {
                        turn_failed_msg = Some(
                            ev.get("error")
                                .and_then(|e| e.get("message"))
                                .and_then(Value::as_str)
                                .map(str::to_string)
                                .unwrap_or_else(|| "codex turn failed".to_string()),
                        );
                    }
                    "error" => {
                        if let Some(m) = ev.get("message").and_then(Value::as_str) {
                            last_stream_error = Some(m.to_string());
                        }
                    }
                    _ => {}
                }
            }
            let status = child.wait().await;
            let stderr_text = stderr_task.await.unwrap_or_default();
            (
                status,
                stderr_text,
                final_text,
                usage_out,
                turn_completed,
                turn_failed_msg,
                last_stream_error,
            )
        };

        let timed_res = if timeout_ms > 0 {
            tokio::time::timeout(Duration::from_millis(timeout_ms), read_flow).await
        } else {
            Ok(read_flow.await)
        };

        if let Ok(mut active) = self.active_pids.lock() {
            active.remove(session_id);
        }

        let was_cancelled = self
            .cancelled
            .lock()
            .map(|mut c| c.remove(session_id))
            .unwrap_or(false);

        if was_cancelled {
            terminate_process_group(pid, 100).await;
            return Ok(PromptOutcome {
                response: String::new(),
                stop_reason: Some("cancelled".to_string()),
                usage: None,
                image_direct_supported: None,
            });
        }

        let Ok((
            wait_res,
            stderr_text,
            final_text,
            usage_out,
            turn_completed,
            turn_failed_msg,
            last_stream_error,
        )) = timed_res
        else {
            terminate_process_group(pid, 100).await;
            return Err(DriverError::Timeout("codex prompt timed out".to_string()));
        };

        let exit_ok = wait_res.map(|s| s.success()).unwrap_or(false);
        let failed = turn_failed_msg.is_some() || !turn_completed || !exit_ok;
        if failed {
            let err_msg = turn_failed_msg
                .or_else(|| {
                    if !turn_completed {
                        last_stream_error.clone()
                    } else {
                        None
                    }
                })
                .unwrap_or_else(|| {
                    let tail = tail_chars(stderr_text.trim(), STDERR_TAIL_MAX_CHARS);
                    if !tail.is_empty() {
                        tail
                    } else if !final_text.trim().is_empty() {
                        tail_chars(final_text.trim(), STDERR_TAIL_MAX_CHARS)
                    } else {
                        "codex process exited without completing turn".to_string()
                    }
                });
            if resume_tid.is_some() && is_missing_session_error(&err_msg) {
                self.forget_thread_id(session_id);
            }
            return Err(classify_turn_error(err_msg));
        }

        Ok(PromptOutcome {
            response: final_text,
            stop_reason: Some("end_turn".to_string()),
            usage: usage_out,
            image_direct_supported: None,
        })
    }

    fn cancel(&self, session_id: &str) {
        if let Ok(mut c) = self.cancelled.lock() {
            c.insert(session_id.to_string());
        }
        let pid_opt = self
            .active_pids
            .lock()
            .ok()
            .and_then(|m| m.get(session_id).copied());
        if let Some(pid) = pid_opt {
            tokio::spawn(async move {
                terminate_process_group(pid, 150).await;
            });
        }
    }

    async fn close_session(&self, session_id: &str, _timeout_ms: u64) {
        if let Ok(mut g) = self.sessions.lock() {
            g.remove(session_id);
        }
    }

    async fn clean_saved_session(&self, session_id: &str) -> bool {
        self.close_session(session_id, 500).await;
        self.forget_thread_id(session_id);
        true
    }

    async fn shutdown(&self) {
        let pids: Vec<u32> = self
            .active_pids
            .lock()
            .map(|mut m| m.drain().map(|(_, pid)| pid).collect())
            .unwrap_or_default();
        for pid in pids {
            terminate_process_group(pid, 200).await;
        }
        if let Ok(mut g) = self.sessions.lock() {
            g.clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn toml_escaping_handles_dotted_keys_and_quotes() {
        assert_eq!(toml_key_segment("harness"), "harness");
        assert_eq!(toml_key_segment("foo.bar"), "\"foo.bar\"");
        assert_eq!(toml_basic_string("a\"b\\c"), "\"a\\\"b\\\\c\"");
        let arr = toml_string_array(&["mcp-stdio".to_string(), "http://x".to_string()]);
        assert_eq!(arr, "[\"mcp-stdio\", \"http://x\"]");
    }

    #[test]
    fn model_and_effort_resolution_handles_suffixes_and_prefixes() {
        let models = vec!["gpt-6.3-astra".to_string(), "custom-high".to_string()];
        assert_eq!(
            resolve_model_and_effort("gpt-6.3-astra", &models, "medium"),
            ("gpt-6.3-astra".to_string(), "medium".to_string())
        );
        assert_eq!(
            resolve_model_and_effort("codex/gpt-6.3-astra-high", &models, "medium"),
            ("gpt-6.3-astra".to_string(), "high".to_string())
        );
        assert_eq!(
            resolve_model_and_effort("gpt-6.3-astra@xhigh", &models, "medium"),
            ("gpt-6.3-astra".to_string(), "xhigh".to_string())
        );
        assert_eq!(
            resolve_model_and_effort("custom-high", &models, "low"),
            ("custom-high".to_string(), "low".to_string())
        );
        assert_eq!(
            resolve_model_and_effort("gpt-6.3-astra-max", &models, "low"),
            ("gpt-6.3-astra".to_string(), "xhigh".to_string())
        );
        assert_eq!(
            resolve_model_and_effort("gpt-6.3-astra", &models, "off"),
            ("gpt-6.3-astra".to_string(), String::new())
        );
    }

    #[test]
    fn missing_session_and_error_classification() {
        assert!(is_missing_session_error(
            "Error: thread/resume: thread/resume failed: no rollout found for thread id 00000000-0000-0000-0000-000000000000 (code -32600)"
        ));
        assert!(!is_missing_session_error("429 Too Many Requests"));
        assert!(classify_turn_error("Not logged in. Run `codex login`".into()).is_auth_error());
        assert!(classify_turn_error("unexpected status 401 Unauthorized".into()).is_auth_error());
        assert!(classify_turn_error("HTTP 429 Too Many Requests".into()).is_rate_limit());
        let rebuildable = classify_turn_error(
            "Error: thread/resume: thread/resume failed: no rollout found for thread id x".into(),
        );
        assert!(rebuildable.is_session_rebuild_eligible());
    }
}
