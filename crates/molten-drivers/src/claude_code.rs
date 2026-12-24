use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use molten_core::config::{CapabilitySnapshot, ClaudeDriverConfig, MoltenConfig, UpstreamKind};
use molten_core::history::PromptBlock;
use molten_core::store::{ensure_dir_0700, write_json_atomic};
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

pub struct ClaudeCodeHarnessDriver {
    cfg: ClaudeDriverConfig,
    state_dir: PathBuf,
    cwd: PathBuf,
    extra_env: HashMap<String, String>,
    capabilities: Mutex<CapabilitySnapshot>,
    sessions: Mutex<HashMap<String, ClaudeSessionState>>,
    active_pids: Mutex<HashMap<String, u32>>,
    cancelled: Mutex<HashSet<String>>,
}

impl ClaudeCodeHarnessDriver {
    pub fn new(
        molten_cfg: &MoltenConfig,
        claude_cfg: &ClaudeDriverConfig,
        state_dir: PathBuf,
        cwd: PathBuf,
        extra_env: HashMap<String, String>,
    ) -> Arc<Self> {
        Arc::new(Self {
            cfg: claude_cfg.clone(),
            state_dir,
            cwd,
            extra_env,
            capabilities: Mutex::new(molten_cfg.default_capabilities()),
            sessions: Mutex::new(HashMap::new()),
            active_pids: Mutex::new(HashMap::new()),
            cancelled: Mutex::new(HashSet::new()),
        })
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
        let full_prompt = prompt_parts.join("\n\n");

        let mut cmd = Command::new(&self.cfg.bin);
        cmd.args([
            "-p",
            "--output-format",
            "stream-json",
            "--verbose",
            "--include-partial-messages",
        ]);
        if !self.cfg.permission_mode.is_empty() {
            cmd.args(["--permission-mode", &self.cfg.permission_mode]);
        }
        if self.cfg.disable_native_tools {
            cmd.args(["--tools", ""]);
        }
        if let Some(mcp_path) = &sess.mcp_config_path {
            if self.cfg.strict_mcp {
                cmd.arg("--strict-mcp-config");
            }
            cmd.arg("--mcp-config").arg(mcp_path);
        }
        if !sess.model_id.is_empty() {
            cmd.args(["--model", &sess.model_id]);
        }
        if sess.session_started {
            cmd.args(["--resume", session_id]);
        } else {
            cmd.args(["--session-id", session_id]);
        }
        cmd.args(&self.cfg.args)
            .current_dir(&self.cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for &(k, v) in NON_INTERACTIVE_ENV {
            cmd.env(k, v);
        }
        for (k, v) in &self.extra_env {
            cmd.env(k, v);
        }
        configure_process_group(&mut cmd);

        let mut child = cmd
            .spawn()
            .map_err(|e| DriverError::Spawn(format!("failed to spawn {}: {e}", self.cfg.bin)))?;
        // Mark started on spawn so cancelled or interrupted turns retry with --resume.
        if let Ok(mut g) = self.sessions.lock()
            && let Some(st) = g.get_mut(session_id)
        {
            st.session_started = true;
        }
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
            .ok_or_else(|| DriverError::Spawn("missing claude stdout".to_string()))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| DriverError::Spawn("missing claude stderr".to_string()))?;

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
            if !streamed_any_text && !final_text.is_empty() {
                on_update(json!({
                    "sessionUpdate": "agent_message_chunk",
                    "content": { "text": final_text }
                }));
            }
            (status, stderr_text, final_text, usage_out, is_err_result)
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

        let Ok((wait_res, stderr_text, final_text, usage_out, is_err_result)) = timed_res else {
            terminate_process_group(pid, 100).await;
            return Err(DriverError::Timeout("claude prompt timed out".to_string()));
        };

        let exit_ok = wait_res.map(|s| s.success()).unwrap_or(false);
        if (!exit_ok || is_err_result) && final_text.is_empty() {
            let msg = if stderr_text.trim().is_empty() {
                "claude process exited without output".to_string()
            } else {
                stderr_text.trim().to_string()
            };
            return Err(DriverError::Rpc(msg));
        }
        if is_err_result {
            return Err(DriverError::Rpc(final_text));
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
        let removed = self
            .sessions
            .lock()
            .ok()
            .and_then(|mut g| g.remove(session_id));
        if let Some(st) = removed
            && let Some(p) = st.mcp_config_path
        {
            let _ = fs::remove_file(p);
        }
    }

    async fn clean_saved_session(&self, session_id: &str) -> bool {
        self.close_session(session_id, 500).await;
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
