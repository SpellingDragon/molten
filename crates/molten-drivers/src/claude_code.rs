use std::collections::{HashMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::fs;
use std::path::{Path, PathBuf};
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

const QODER_APP_ELECTRON_BIN: &str = "/Applications/Qoder.app/Contents/MacOS/Qoder";
const QODER_APP_WORKER_JS: &str =
    "/Applications/Qoder.app/Contents/Resources/app/resources/bin/worker/dist/main.js";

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
        let is_qoder = claude_cfg.is_qoder_profile(&molten_cfg.upstream);
        Self::build(molten_cfg, claude_cfg, state_dir, cwd, extra_env, is_qoder)
    }

    pub fn with_qoder(
        molten_cfg: &MoltenConfig,
        qoder_cfg: &ClaudeDriverConfig,
        state_dir: PathBuf,
        cwd: PathBuf,
        extra_env: HashMap<String, String>,
    ) -> Arc<Self> {
        Self::build(molten_cfg, qoder_cfg, state_dir, cwd, extra_env, true)
    }

    fn build(
        molten_cfg: &MoltenConfig,
        cfg: &ClaudeDriverConfig,
        state_dir: PathBuf,
        cwd: PathBuf,
        extra_env: HashMap<String, String>,
        is_qoder: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            cfg: cfg.clone(),
            is_qoder,
            state_dir,
            cwd,
            extra_env,
            capabilities: Mutex::new(molten_cfg.default_capabilities()),
            sessions: Mutex::new(HashMap::new()),
            active_pids: Mutex::new(HashMap::new()),
            cancelled: Mutex::new(HashSet::new()),
        })
    }

    pub fn is_qoder(&self) -> bool {
        self.is_qoder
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

        let mut child = cmd
            .spawn()
            .map_err(|e| DriverError::Spawn(format!("failed to spawn {program}: {e}")))?;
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
        let first = driver
            .prompt(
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

        let second = driver
            .prompt(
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
        let electron_outcome = electron_driver
            .prompt(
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
}
