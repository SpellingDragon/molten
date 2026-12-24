use std::collections::HashSet;
use std::fs;
use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use molten_core::config::{CapabilitySnapshot, MoltenConfig, UpstreamKind};
use molten_core::context_store::ContextStore;
use molten_core::history::PromptBlock;
use molten_core::session::BranchBook;
use molten_core::store::{RequestLogger, home_dir};
use molten_core::tasks::TaskLedger;
use molten_core::trace::TraceRecorder;
use molten_core::translate::{ModelEntry, UpstreamUsage};
use molten_drivers::{
    DriverError, OpenedSession, PromptOutcome, ReasoningDriver, SessionOpenOptions, UpdateCallback,
};
use molten_mcp::pool::{McpPoolManager, McpPoolManagerConfig};
use molten_server::{TurnEngine, build_router, start_server};
use regex::Regex;
use serde_json::{Value, json};
use tempfile::{TempDir, tempdir};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("workspace root")
}

fn collect_repo_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    let mut sorted: Vec<PathBuf> = entries.filter_map(|e| e.ok().map(|x| x.path())).collect();
    sorted.sort();
    for path in sorted {
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if matches!(name, ".git" | "target" | ".DS_Store" | "openspec") {
            continue;
        }
        if path.is_dir() {
            collect_repo_files(&path, out);
        } else if path.is_file() {
            out.push(path);
        }
    }
}

fn contains_emoji(text: &str) -> Option<char> {
    text.chars().find(|&c| {
        let u = c as u32;
        (0x1F300..=0x1FAFF).contains(&u)
            || (0x2600..=0x27BF).contains(&u)
            || (0xFE00..=0xFE0F).contains(&u)
    })
}

fn contains_box_drawing(text: &str) -> Option<char> {
    text.chars()
        .find(|&c| ('\u{2500}'..='\u{257F}').contains(&c))
}

#[test]
fn c1_repository_hygiene_and_harness_doc_registry() {
    let root = workspace_root();
    for required in [
        "LICENSE",
        "Cargo.toml",
        "README.md",
        "AGENTS.md",
        "CONTRIBUTING.md",
        "SECURITY.md",
        "config.example.toml",
        "config.example.json",
        ".github/workflows/ci.yml",
        ".github/workflows/release.yml",
        "docs/ARCHITECTURE.md",
        "docs/PROTOCOLS.md",
        "docs/DRIVERS.md",
        "docs/OPERATIONS.md",
        "docs/harnesses/README.md",
    ] {
        assert!(
            root.join(required).is_file(),
            "missing required open-source file: {required}"
        );
    }

    let license_text = fs::read_to_string(root.join("LICENSE")).expect("read LICENSE");
    assert!(
        license_text.contains("MITNC-1.0")
            && license_text.contains("SPDX-License-Identifier: LicenseRef-MITNC-1.0"),
        "LICENSE must contain MITNC-1.0 header and SPDX identifier"
    );

    let ex_toml =
        MoltenConfig::load_from_path(&root.join("config.example.toml")).expect("example toml");
    let ex_json =
        MoltenConfig::load_from_path(&root.join("config.example.json")).expect("example json");
    assert_eq!(ex_toml.port, ex_json.port);

    let harnesses_dir = root.join("docs/harnesses");
    let harness_index =
        fs::read_to_string(harnesses_dir.join("README.md")).expect("read harnesses/README.md");
    let link_re = Regex::new(r"\]\(([a-z0-9_-]+\.md)\)").unwrap();
    let indexed_docs: HashSet<String> = link_re
        .captures_iter(&harness_index)
        .map(|c| c[1].to_string())
        .collect();

    let mut actual_docs = HashSet::new();
    let required_headings = [
        "## 1. 接入方式",
        "## 2. 请求特征",
        "## 3. 桥的处理链路",
        "## 4. 校准点",
        "## 5. 验证",
        "## 6. 已知限制",
    ];
    for entry in fs::read_dir(&harnesses_dir).expect("read harnesses dir") {
        let path = entry.expect("dir entry").path();
        let Some(fname) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if fname == "README.md" || !fname.ends_with(".md") {
            continue;
        }
        actual_docs.insert(fname.to_string());
        let doc = fs::read_to_string(&path).expect("read harness doc");
        for h in required_headings {
            assert!(
                doc.contains(h),
                "harness doc {fname} missing required heading `{h}`"
            );
        }
        assert!(
            doc.contains("```mermaid"),
            "harness doc {fname} must include at least one mermaid diagram"
        );
    }
    assert!(
        !actual_docs.is_empty(),
        "must register at least one harness"
    );
    assert_eq!(
        indexed_docs, actual_docs,
        "docs/harnesses/README.md links must match docs/harnesses/*.md 1:1"
    );

    let personal_home = home_dir().to_string_lossy().to_string();
    let mac_user_path_re = Regex::new(r"/Users/[A-Za-z0-9._-]+").unwrap();
    let secret_re = Regex::new(
        r"(?:AIzaSy[0-9A-Za-z_-]{33}|sk-ant-[0-9A-Za-z_-]{20,}|ghp_[0-9A-Za-z]{30,}|AKIA[0-9A-Z]{16})",
    )
    .unwrap();

    let mut all_files = Vec::new();
    collect_repo_files(&root, &mut all_files);
    assert!(!all_files.is_empty());

    for file in all_files {
        let rel = file
            .strip_prefix(&root)
            .unwrap_or(&file)
            .display()
            .to_string();
        let Ok(content) = fs::read_to_string(&file) else {
            continue;
        };
        if personal_home.len() > 4 && personal_home != "." {
            assert!(
                !content.contains(&personal_home),
                "leaked personal home directory in {rel}"
            );
        }
        assert!(
            !mac_user_path_re.is_match(&content),
            "leaked /Users/<name> path in {rel}"
        );
        if rel != "crates/molten-cli/tests/contracts.rs" {
            assert!(
                !secret_re.is_match(&content),
                "potential credential pattern found in {rel}"
            );
        }
        if let Some(em) = contains_emoji(&content) {
            panic!(
                "emoji character {:?} (U+{:04X}) found in {rel}",
                em, em as u32
            );
        }
        if rel.ends_with(".md")
            && let Some(bx) = contains_box_drawing(&content)
        {
            panic!(
                "ASCII/Unicode box-drawing char {:?} found in markdown {rel}; use mermaid instead",
                bx
            );
        }
    }
}

#[derive(Debug, Clone)]
struct RecordedSession {
    session_id: String,
    mcp_url: Option<String>,
    mcp_token: Option<String>,
}

#[derive(Debug, Clone)]
struct RecordedPrompt {
    session_id: String,
    blocks: Vec<PromptBlock>,
}

type PromptScript = Arc<
    dyn Fn(
            RecordedSession,
            Vec<PromptBlock>,
            UpdateCallback,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<PromptOutcome, DriverError>> + Send>,
        > + Send
        + Sync,
>;

struct MockHarnessDriver {
    caps: Mutex<CapabilitySnapshot>,
    next_session_num: AtomicUsize,
    sessions: Mutex<Vec<RecordedSession>>,
    closed_sessions: Mutex<Vec<String>>,
    cancelled_sessions: Mutex<Vec<String>>,
    prompts: Mutex<Vec<RecordedPrompt>>,
    script: Mutex<PromptScript>,
    fail_set_model: bool,
}

impl MockHarnessDriver {
    fn new(image_direct: bool, script: PromptScript) -> Arc<Self> {
        Self::new_inner(image_direct, script, false)
    }

    fn new_with_set_model_error(image_direct: bool, script: PromptScript) -> Arc<Self> {
        Self::new_inner(image_direct, script, true)
    }

    fn new_inner(image_direct: bool, script: PromptScript, fail_set_model: bool) -> Arc<Self> {
        let mut snap = MoltenConfig::default().default_capabilities();
        snap.image_direct = image_direct;
        snap.fallback.image_direct = !image_direct;
        Arc::new(Self {
            caps: Mutex::new(snap),
            next_session_num: AtomicUsize::new(1),
            sessions: Mutex::new(Vec::new()),
            closed_sessions: Mutex::new(Vec::new()),
            cancelled_sessions: Mutex::new(Vec::new()),
            prompts: Mutex::new(Vec::new()),
            script: Mutex::new(script),
            fail_set_model,
        })
    }

    fn prompt_count(&self) -> usize {
        self.prompts.lock().unwrap().len()
    }

    fn recorded_prompts(&self) -> Vec<RecordedPrompt> {
        self.prompts.lock().unwrap().clone()
    }

    fn closed_count(&self) -> usize {
        self.closed_sessions.lock().unwrap().len()
    }

    fn parse_mcp_spec(opts: &SessionOpenOptions) -> (Option<String>, Option<String>) {
        let Some(first) = opts.mcp_servers.first() else {
            return (None, None);
        };
        let Some(args) = first.get("args").and_then(Value::as_array) else {
            return (None, None);
        };
        let url = args.get(1).and_then(Value::as_str).map(ToOwned::to_owned);
        let tok = args.get(2).and_then(Value::as_str).map(ToOwned::to_owned);
        (url, tok)
    }
}

#[async_trait]
impl ReasoningDriver for MockHarnessDriver {
    fn kind(&self) -> UpstreamKind {
        UpstreamKind::ClaudeCode
    }

    fn display_name(&self) -> &'static str {
        "mock-harness"
    }

    fn capabilities(&self) -> CapabilitySnapshot {
        self.caps.lock().unwrap().clone()
    }

    fn set_capabilities(&self, snapshot: CapabilitySnapshot) {
        *self.caps.lock().unwrap() = snapshot;
    }

    async fn list_models(&self) -> Result<Vec<ModelEntry>, DriverError> {
        Ok(vec![
            ModelEntry {
                id: "claude-sonnet-4-6".into(),
                name: "Claude Sonnet 4.6".into(),
            },
            ModelEntry {
                id: "claude-haiku-4-5".into(),
                name: "Claude Haiku 4.5".into(),
            },
        ])
    }

    async fn new_session(&self, opts: SessionOpenOptions) -> Result<OpenedSession, DriverError> {
        let n = self.next_session_num.fetch_add(1, Ordering::SeqCst);
        let sid = format!("mock-sess-{n}");
        let (mcp_url, mcp_token) = Self::parse_mcp_spec(&opts);
        self.sessions.lock().unwrap().push(RecordedSession {
            session_id: sid.clone(),
            mcp_url,
            mcp_token,
        });
        Ok(OpenedSession {
            session_id: sid,
            models: self.list_models().await?,
        })
    }

    async fn load_session(
        &self,
        session_id: &str,
        opts: SessionOpenOptions,
    ) -> Result<OpenedSession, DriverError> {
        let (mcp_url, mcp_token) = Self::parse_mcp_spec(&opts);
        self.sessions.lock().unwrap().push(RecordedSession {
            session_id: session_id.to_string(),
            mcp_url,
            mcp_token,
        });
        Ok(OpenedSession {
            session_id: session_id.to_string(),
            models: self.list_models().await?,
        })
    }

    async fn set_model(&self, _session_id: &str, _model_id: &str) -> Result<(), DriverError> {
        if self.fail_set_model {
            return Err(DriverError::Rpc(
                "Unknown config option: reasoning_effort".to_string(),
            ));
        }
        Ok(())
    }

    async fn prompt(
        &self,
        session_id: &str,
        blocks: Vec<PromptBlock>,
        _timeout_ms: u64,
        on_update: UpdateCallback,
    ) -> Result<PromptOutcome, DriverError> {
        self.prompts.lock().unwrap().push(RecordedPrompt {
            session_id: session_id.to_string(),
            blocks: blocks.clone(),
        });
        let rec = self
            .sessions
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|s| s.session_id == session_id)
            .cloned()
            .unwrap_or(RecordedSession {
                session_id: session_id.to_string(),
                mcp_url: None,
                mcp_token: None,
            });
        let handler = self.script.lock().unwrap().clone();
        handler(rec, blocks, on_update).await
    }

    fn cancel(&self, session_id: &str) {
        self.cancelled_sessions
            .lock()
            .unwrap()
            .push(session_id.to_string());
    }

    async fn close_session(&self, session_id: &str, _timeout_ms: u64) {
        self.closed_sessions
            .lock()
            .unwrap()
            .push(session_id.to_string());
    }

    async fn shutdown(&self) {}
}

struct TestGateway {
    _tmp: TempDir,
    state_dir: PathBuf,
    addr: SocketAddr,
    key: String,
    engine: Arc<TurnEngine>,
    driver: Arc<MockHarnessDriver>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: Option<tokio::task::JoinHandle<()>>,
}

impl TestGateway {
    async fn start(image_direct: bool, script: PromptScript) -> Self {
        Self::start_inner(image_direct, script, false).await
    }

    async fn start_with_failing_set_model(script: PromptScript) -> Self {
        Self::start_inner(false, script, true).await
    }

    async fn start_inner(image_direct: bool, script: PromptScript, fail_set_model: bool) -> Self {
        let tmp = tempdir().expect("tempdir");
        let state_dir = tmp.path().to_path_buf();
        let key = "molten_test_contract_gateway_key".to_string();
        let mut cfg = MoltenConfig {
            host: "127.0.0.1".into(),
            port: 0,
            key: key.clone(),
            min_interval_ms: 0,
            jitter_ms: 0,
            upstream: "claude-code".into(),
            ..Default::default()
        };
        cfg.acp.mcp_only = false;

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        cfg.port = addr.port();

        let logger = Arc::new(RequestLogger::new(&state_dir));
        let task_ledger = Arc::new(TaskLedger::new(&state_dir));
        let book = Arc::new(BranchBook::new(&state_dir));
        let context_store = Arc::new(ContextStore::new(
            &state_dir,
            Some(3_600_000),
            Some(50),
            Some(32 * 1024 * 1024),
        ));
        let trace_recorder = Arc::new(TraceRecorder::from_acp_config(&cfg.acp, &state_dir));
        let exe_path = PathBuf::from(env!("CARGO_BIN_EXE_molten"));
        let mcp_pool = McpPoolManager::new(
            McpPoolManagerConfig {
                dir: state_dir.clone(),
                exe_path,
                max_live_mcp_sessions: 16,
                mcp_ready_wait_ms: 0,
                mcp_ready_retries: 0,
                mcp_shutdown_timeout_ms: 200,
                mcp_notify_timeout_ms: 1_000,
                compaction_max_block_reads: 8,
                safe_shutdown: true,
            },
            logger.clone(),
            task_ledger.clone(),
            context_store.clone(),
            book.clone(),
        );
        mcp_pool.set_port(addr.port());

        let driver = if fail_set_model {
            MockHarnessDriver::new_with_set_model_error(image_direct, script)
        } else {
            MockHarnessDriver::new(image_direct, script)
        };
        let dyn_driver: Arc<dyn ReasoningDriver> = driver.clone();
        let engine = TurnEngine::new(
            cfg,
            state_dir.clone(),
            Some(dyn_driver),
            None,
            book,
            task_ledger,
            context_store,
            Some(mcp_pool),
            trace_recorder,
            logger,
        );
        engine.ensure_driver_ready().await.expect("driver ready");

        let router = build_router(engine.clone());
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

        Self {
            _tmp: tmp,
            state_dir,
            addr,
            key,
            engine,
            driver,
            shutdown_tx: Some(shutdown_tx),
            join: Some(join),
        }
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}{}", self.addr, path)
    }

    fn read_request_logs(&self) -> Vec<Value> {
        let Ok(raw) = fs::read_to_string(self.state_dir.join("requests.jsonl")) else {
            return Vec::new();
        };
        raw.lines()
            .filter_map(|l| serde_json::from_str::<Value>(l).ok())
            .collect()
    }

    async fn stop(&mut self) {
        self.engine.shutdown("test_end").await;
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(j) = self.join.take() {
            let _ = tokio::time::timeout(Duration::from_secs(2), j).await;
        }
    }
}

async fn call_internal_mcp(url: &str, token: &str, payload: Value) -> (u16, Value) {
    let client = reqwest::Client::new();
    let resp = client
        .post(url)
        .header("x-bridge-mcp-token", token)
        .json(&payload)
        .send()
        .await
        .expect("internal mcp post");
    let code = resp.status().as_u16();
    let body = resp.json::<Value>().await.unwrap_or_else(|_| json!({}));
    (code, body)
}

#[tokio::test]
async fn c2_branch_creation_mcp_catalog_and_multi_protocol_continuation() {
    let observed_tools: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let observed_env: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));
    let tools_capture = observed_tools.clone();
    let env_capture = observed_env.clone();

    let script: PromptScript = Arc::new(move |sess, _blocks, on_update| {
        let tools_capture = tools_capture.clone();
        let env_capture = env_capture.clone();
        Box::pin(async move {
            if let (Some(url), Some(tok)) = (&sess.mcp_url, &sess.mcp_token) {
                let (code, list_val) =
                    call_internal_mcp(url, tok, json!({ "method": "tools/list" })).await;
                assert_eq!(code, 200);
                let names: Vec<String> = list_val["tools"]
                    .as_array()
                    .expect("tools array")
                    .iter()
                    .filter_map(|t| t["name"].as_str().map(ToOwned::to_owned))
                    .collect();
                *tools_capture.lock().unwrap() = names;

                let (rc_code, rc_val) = call_internal_mcp(
                    url,
                    tok,
                    json!({
                        "method": "tools/call",
                        "requestId": "req-rt-1",
                        "conversationId": sess.session_id,
                        "name": "get_runtime_context",
                        "arguments": { "section": "environment" }
                    }),
                )
                .await;
                assert_eq!(rc_code, 200);
                let env_txt = rc_val["content"][0]["text"]
                    .as_str()
                    .unwrap_or("")
                    .to_string();
                if !env_txt.is_empty() {
                    *env_capture.lock().unwrap() = env_txt;
                }
            }
            on_update(json!({
                "sessionUpdate": "agent_thought_chunk",
                "content": { "type": "text", "text": "Analyzing workspace." }
            }));
            on_update(json!({
                "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": "Turn reply OK." }
            }));
            Ok(PromptOutcome {
                response: "Turn reply OK.".into(),
                stop_reason: Some("end_turn".into()),
                usage: Some(UpstreamUsage {
                    input_tokens: 300,
                    cached_read_tokens: 50,
                    output_tokens: 40,
                    thought_tokens: 15,
                    total_tokens: None,
                }),
                image_direct_supported: None,
            })
        })
    });

    let mut gw = TestGateway::start(false, script).await;
    let client = reqwest::Client::new();

    let unauth = client
        .get(gw.url("/v1/models"))
        .header("authorization", "Bearer wrong_key")
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status().as_u16(), 401);

    let models_res = client
        .get(gw.url("/v1/models"))
        .header("authorization", format!("Bearer {}", gw.key))
        .send()
        .await
        .unwrap();
    assert_eq!(models_res.status().as_u16(), 200);

    let client_tools = json!([
        {
            "type": "function",
            "function": {
                "name": "Read",
                "description": "Read a workspace file",
                "parameters": { "type": "object", "properties": { "file_path": { "type": "string" } } }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "Bash",
                "description": "Execute shell command",
                "parameters": { "type": "object", "properties": { "command": { "type": "string" } } }
            }
        }
    ]);

    let turn1_body = json!({
        "model": "claude-sonnet-4-6",
        "tools": client_tools,
        "messages": [
            { "role": "system", "content": "System rules v1." },
            {
                "role": "user",
                "content": "<system-reminder>\nAs you answer the user's questions, you can use the following context:\n# Environment\nprimary_repo=/workspace/demo\n</system-reminder>\nExplain the workspace layout."
            }
        ]
    });

    let r1 = client
        .post(gw.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw.key))
        .header("x-session-id", "client-conv-c2")
        .json(&turn1_body)
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status().as_u16(), 200);
    let r1_json: Value = r1.json().await.unwrap();
    assert_eq!(
        r1_json["choices"][0]["message"]["content"],
        "Turn reply OK."
    );

    let exposed = observed_tools.lock().unwrap().clone();
    for expected in [
        "Read",
        "Bash",
        "harness_control_plane",
        "get_runtime_context",
        "get_context_block",
        "task_result",
    ] {
        assert!(
            exposed.iter().any(|n| n == expected),
            "MCP catalog missing {expected}: {exposed:?}"
        );
    }
    assert!(
        observed_env
            .lock()
            .unwrap()
            .contains("primary_repo=/workspace/demo"),
        "get_runtime_context must serve volatile environment block"
    );
    assert_eq!(gw.engine.book.size(), 1);

    let first_prompt_text = gw.driver.recorded_prompts()[0]
        .blocks
        .iter()
        .filter_map(|b| match b {
            PromptBlock::Text { text } => Some(text.as_str()),
            PromptBlock::Image { .. } => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        !first_prompt_text.contains("Earlier conversation"),
        "first turn must not inject spurious history separator"
    );

    let turn2_body = json!({
        "model": "claude-sonnet-4-6",
        "tools": client_tools,
        "messages": [
            { "role": "system", "content": "System rules v2 updated." },
            {
                "role": "user",
                "content": "<system-reminder>\nAs you answer the user's questions, you can use the following context:\n# Environment\nprimary_repo=/workspace/demo\ngit_head=abc1234\n</system-reminder>\nExplain the workspace layout."
            },
            { "role": "assistant", "content": "Turn reply OK." },
            { "role": "user", "content": "Now inspect the second crate." }
        ]
    });
    let r2 = client
        .post(gw.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw.key))
        .header("x-session-id", "client-conv-c2")
        .json(&turn2_body)
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status().as_u16(), 200);
    assert_eq!(gw.engine.book.size(), 1);

    let prompts = gw.driver.recorded_prompts();
    assert_eq!(prompts.len(), 2);
    assert_eq!(
        prompts[0].session_id, prompts[1].session_id,
        "turn 2 must continue on the same upstream session despite volatile block refresh"
    );
    let second_text = prompts[1]
        .blocks
        .iter()
        .filter_map(|b| match b {
            PromptBlock::Text { text } => Some(text.as_str()),
            PromptBlock::Image { .. } => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(second_text.contains("System rules v2 updated."));
    assert!(second_text.contains("Now inspect the second crate."));
    assert!(
        !second_text.contains("Explain the workspace layout."),
        "incremental continuation must not replay turn 1 user text"
    );

    let anth_sse = client
        .post(gw.url("/v1/messages"))
        .header("x-api-key", &gw.key)
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "stream": true,
            "max_tokens": 1024,
            "messages": [{ "role": "user", "content": "Stream via Anthropic Messages" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(anth_sse.status().as_u16(), 200);
    let sse_text = anth_sse.text().await.unwrap();
    assert!(sse_text.contains("event: message_start"));
    assert!(sse_text.contains("thinking_delta"));
    assert!(sse_text.contains("Turn reply OK."));
    assert!(sse_text.contains("event: message_stop"));

    let resp_api = client
        .post(gw.url("/v1/responses"))
        .header("authorization", format!("Bearer {}", gw.key))
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "input": "Hello via OpenAI Responses API"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp_api.status().as_u16(), 200);
    let resp_json: Value = resp_api.json().await.unwrap();
    assert_eq!(resp_json["object"], "response");

    gw.stop().await;
}

#[tokio::test]
async fn c3_ephemeral_isolation_compaction_readonly_mcp_and_quote_immunity() {
    let compaction_tools_seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let comp_tools_cl = compaction_tools_seen.clone();

    let script: PromptScript = Arc::new(move |sess, blocks, _on_update| {
        let comp_tools_cl = comp_tools_cl.clone();
        Box::pin(async move {
            let joined = blocks
                .iter()
                .filter_map(|b| match b {
                    PromptBlock::Text { text } => Some(text.as_str()),
                    PromptBlock::Image { .. } => None,
                })
                .collect::<Vec<_>>()
                .join("\n");
            if joined.contains("context checkpoint compaction")
                && let (Some(url), Some(tok)) = (&sess.mcp_url, &sess.mcp_token)
            {
                let (code, list_val) =
                    call_internal_mcp(url, tok, json!({ "method": "tools/list" })).await;
                assert_eq!(code, 200);
                let names: Vec<String> = list_val["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter_map(|t| t["name"].as_str().map(ToOwned::to_owned))
                    .collect();
                *comp_tools_cl.lock().unwrap() = names;
            }
            Ok(PromptOutcome {
                response: "Completed.".into(),
                stop_reason: Some("end_turn".into()),
                usage: None,
                image_direct_supported: None,
            })
        })
    });

    let mut gw = TestGateway::start(false, script).await;
    let client = reqwest::Client::new();

    let main_t1 = client
        .post(gw.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw.key))
        .header("x-session-id", "c3-main")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "messages": [{ "role": "user", "content": "Start main engineering session." }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(main_t1.status().as_u16(), 200);
    assert_eq!(gw.engine.book.size(), 1);
    let main_sid = gw.engine.book.all()[0].session_id.clone();

    for eph_body in [
        json!({
            "model": "claude-sonnet-4-6",
            "messages": [{ "role": "user", "content": "Create a concise title for an AI coding-assistant session based on the transcript." }]
        }),
        json!({
            "model": "claude-sonnet-4-6",
            "messages": [{ "role": "user", "content": "Suggestion engine for an AI assistant's input box. Propose next prompt." }]
        }),
        json!({
            "model": "claude-sonnet-4-6",
            "messages": [
                { "role": "system", "content": "REVIEW_POLICY You are the final authorization reviewer for exactly one pending tool call." },
                { "role": "user", "content": "Tool: Bash" }
            ]
        }),
    ] {
        let res = client
            .post(gw.url("/v1/chat/completions"))
            .header("authorization", format!("Bearer {}", gw.key))
            .header("x-session-id", "c3-main")
            .json(&eph_body)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status().as_u16(), 200);
    }

    let large_compaction = json!({
        "model": "claude-sonnet-4-6",
        "tools": [{
            "type": "function",
            "function": { "name": "Bash", "parameters": { "type": "object" } }
        }],
        "messages": [
            { "role": "user", "content": "X".repeat(38_000) },
            { "role": "assistant", "content": "Earlier output." },
            { "role": "user", "content": "You are performing a context checkpoint compaction. Summarize prior progress." }
        ]
    });
    let comp_res = client
        .post(gw.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw.key))
        .header("x-deepseek-harness-compact", "1")
        .json(&large_compaction)
        .send()
        .await
        .unwrap();
    assert_eq!(comp_res.status().as_u16(), 200);
    assert_eq!(
        *compaction_tools_seen.lock().unwrap(),
        vec!["get_context_block".to_string()],
        "large compaction must mount read-only get_context_block and zero write tools"
    );

    assert_eq!(
        gw.engine.book.size(),
        1,
        "ephemeral side-channels must not add branches to BranchBook"
    );
    assert!(gw.driver.closed_count() >= 4);

    let quoted_followup = client
        .post(gw.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw.key))
        .header("x-session-id", "c3-main")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "messages": [
                { "role": "user", "content": "Start main engineering session." },
                { "role": "assistant", "content": "Completed." },
                { "role": "user", "content": "In anchors.rs, explain why strings like `Create a concise title for an AI coding-assistant session` are anchored only at paragraph start." }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(quoted_followup.status().as_u16(), 200);
    let last_prompt = gw.driver.recorded_prompts().last().cloned().unwrap();
    assert_eq!(
        last_prompt.session_id, main_sid,
        "normal message quoting side-channel phrase mid-sentence must continue on main branch"
    );

    gw.stop().await;
}

#[tokio::test]
async fn c3b_ephemeral_set_model_failure_cleans_busy_and_live_sessions() {
    let script: PromptScript = Arc::new(|_, _, _| {
        Box::pin(async {
            Ok(PromptOutcome {
                response: "unexpected".into(),
                stop_reason: Some("end_turn".into()),
                usage: None,
                image_direct_supported: None,
            })
        })
    });
    let mut gw = TestGateway::start_with_failing_set_model(script).await;
    let client = reqwest::Client::new();

    let res = client
        .post(gw.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw.key))
        .header("x-session-id", "c3b-eph-fail")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "messages": [{ "role": "user", "content": "Create a concise title for an AI coding-assistant session based on the transcript." }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status().as_u16(), 502);

    let health: Value = client
        .get(gw.url("/health"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        health["busySessions"], 0,
        "failed ephemeral session setup must not leak busySessions: {health}"
    );
    assert_eq!(
        health["liveCount"], 0,
        "failed ephemeral session setup must not leak live sessions: {health}"
    );
    assert_eq!(gw.driver.prompt_count(), 0);

    gw.stop().await;
}

#[tokio::test]
async fn c4_c8_compaction_checkpoint_externalization_and_tool_choice_none_zero_phantom() {
    let paged_block_content: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));
    let paged_cl = paged_block_content.clone();
    let none_tools_count: Arc<Mutex<Option<usize>>> = Arc::new(Mutex::new(None));
    let none_tools_cl = none_tools_count.clone();

    let cb_re = Regex::new(r"\[context-block id=(cb-[a-z0-9]+)").unwrap();

    let script: PromptScript = Arc::new(move |sess, blocks, _on_update| {
        let paged_cl = paged_cl.clone();
        let none_tools_cl = none_tools_cl.clone();
        let cb_re = cb_re.clone();
        Box::pin(async move {
            let joined = blocks
                .iter()
                .filter_map(|b| match b {
                    PromptBlock::Text { text } => Some(text.as_str()),
                    PromptBlock::Image { .. } => None,
                })
                .collect::<Vec<_>>()
                .join("\n");

            if let (Some(url), Some(tok)) = (&sess.mcp_url, &sess.mcp_token) {
                if let Some(caps) = cb_re.captures(&joined) {
                    let bid = caps[1].to_string();
                    let (code, val) = call_internal_mcp(
                        url,
                        tok,
                        json!({
                            "method": "tools/call",
                            "requestId": "req-cb-1",
                            "conversationId": sess.session_id,
                            "name": "get_context_block",
                            "arguments": { "block_id": bid, "offset": 0, "limit": 1024 }
                        }),
                    )
                    .await;
                    assert_eq!(code, 200);
                    *paged_cl.lock().unwrap() =
                        val["content"][0]["text"].as_str().unwrap_or("").to_string();
                } else if joined.contains("Verify zero phantom pointers") {
                    let (_, list_val) =
                        call_internal_mcp(url, tok, json!({ "method": "tools/list" })).await;
                    *none_tools_cl.lock().unwrap() =
                        Some(list_val["tools"].as_array().map_or(0, Vec::len));
                }
            }

            Ok(PromptOutcome {
                response: "Checked.".into(),
                stop_reason: Some("end_turn".into()),
                usage: None,
                image_direct_supported: None,
            })
        })
    });

    let mut gw = TestGateway::start(false, script).await;
    let client = reqwest::Client::new();

    let c4_res = client
        .post(gw.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw.key))
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "tools": [{ "type": "function", "function": { "name": "Read", "parameters": { "type": "object" } } }],
            "messages": [
                {
                    "role": "user",
                    "content": "This session is being continued from a previous conversation that ran out of context.\nSummary: built core crate."
                },
                { "role": "assistant", "content": format!("LARGE_PRIOR_MARKER_{}", "Z".repeat(38_000)) },
                { "role": "user", "content": "Continue with server integration." }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(c4_res.status().as_u16(), 200);
    let c4_prompt = gw.driver.recorded_prompts()[0]
        .blocks
        .iter()
        .filter_map(|b| match b {
            PromptBlock::Text { text } => Some(text.as_str()),
            PromptBlock::Image { .. } => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(c4_prompt.contains("=== Compaction boundary"));
    assert!(c4_prompt.contains("[context-block id=cb-"));
    assert!(c4_prompt.contains("Continue with server integration."));
    assert!(
        paged_block_content
            .lock()
            .unwrap()
            .contains("LARGE_PRIOR_MARKER_"),
        "persisted cb-* block must be readable via loopback get_context_block"
    );

    let c8_res = client
        .post(gw.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw.key))
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "tool_choice": "none",
            "tools": [{ "type": "function", "function": { "name": "Read", "parameters": { "type": "object" } } }],
            "messages": [
                { "role": "user", "content": "Y".repeat(42_000) },
                { "role": "assistant", "content": "Prior reply." },
                { "role": "user", "content": "Verify zero phantom pointers." }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(c8_res.status().as_u16(), 200);
    assert_eq!(
        *none_tools_count.lock().unwrap(),
        Some(0),
        "tool_choice=none must expose 0 MCP tools"
    );
    let c8_prompt = gw.driver.recorded_prompts()[1]
        .blocks
        .iter()
        .filter_map(|b| match b {
            PromptBlock::Text { text } => Some(text.as_str()),
            PromptBlock::Image { .. } => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(!c8_prompt.contains("cb-"));
    assert!(c8_prompt.contains("[omitted"));

    gw.stop().await;
}

#[tokio::test]
async fn c5_c7_c9_tool_batching_suspend_replay_conflict_spill_and_dual_ledger() {
    let tool_outputs_received: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let received_cl = tool_outputs_received.clone();

    let script: PromptScript = Arc::new(move |sess, _blocks, _on_update| {
        let received_cl = received_cl.clone();
        Box::pin(async move {
            let url = sess.mcp_url.expect("mcp_url");
            let tok = sess.mcp_token.expect("mcp_token");
            let sid = sess.session_id.clone();

            let url2 = url.clone();
            let tok2 = tok.clone();
            let sid2 = sid.clone();

            let call_a = tokio::spawn(async move {
                call_internal_mcp(
                    &url,
                    &tok,
                    json!({
                        "method": "tools/call",
                        "requestId": "mcp-call-1",
                        "conversationId": sid,
                        "name": "Read",
                        "arguments": { "file_path": "/workspace/Cargo.toml" }
                    }),
                )
                .await
            });
            let call_b = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(5)).await;
                call_internal_mcp(
                    &url2,
                    &tok2,
                    json!({
                        "method": "tools/call",
                        "requestId": "mcp-call-2",
                        "conversationId": sid2,
                        "name": "Bash",
                        "arguments": { "command": "cargo test", "timeout": 600_000 }
                    }),
                )
                .await
            });

            let (r1, r2) = tokio::join!(call_a, call_b);
            let (code1, val1) = r1.unwrap();
            let (code2, val2) = r2.unwrap();
            assert_eq!(code1, 200);
            assert_eq!(code2, 200);
            received_cl.lock().unwrap().push(
                val1["content"][0]["text"]
                    .as_str()
                    .unwrap_or("")
                    .to_string(),
            );
            received_cl.lock().unwrap().push(
                val2["content"][0]["text"]
                    .as_str()
                    .unwrap_or("")
                    .to_string(),
            );

            Ok(PromptOutcome {
                response: "Both tools analyzed.".into(),
                stop_reason: Some("end_turn".into()),
                usage: Some(UpstreamUsage {
                    input_tokens: 1_600,
                    cached_read_tokens: 400,
                    output_tokens: 220,
                    thought_tokens: 50,
                    total_tokens: None,
                }),
                image_direct_supported: None,
            })
        })
    });

    let mut gw = TestGateway::start(false, script).await;
    let client = reqwest::Client::new();

    let tools = json!([
        {
            "type": "function",
            "function": {
                "name": "Read",
                "parameters": {
                    "type": "object",
                    "properties": { "file_path": { "type": "string" } }
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "Bash",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "command": { "type": "string" },
                        "timeout": { "type": "number" },
                        "run_in_background": { "type": "boolean" }
                    }
                }
            }
        }
    ]);

    let req1 = json!({
        "model": "claude-sonnet-4-6",
        "tools": tools,
        "messages": [
            { "role": "user", "content": "Read Cargo.toml and run cargo test." }
        ]
    });

    let suspend_res = client
        .post(gw.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw.key))
        .header("x-session-id", "c5-chain")
        .json(&req1)
        .send()
        .await
        .unwrap();
    assert_eq!(suspend_res.status().as_u16(), 200);
    let suspend_json: Value = suspend_res.json().await.unwrap();
    assert_eq!(suspend_json["choices"][0]["finish_reason"], "tool_calls");
    let tool_calls = suspend_json["choices"][0]["message"]["tool_calls"]
        .as_array()
        .expect("batched tool_calls");
    assert_eq!(
        tool_calls.len(),
        2,
        "50ms/25ms batching window must coalesce parallel MCP calls"
    );
    assert!(suspend_json["usage"]["prompt_tokens"].as_u64().unwrap() > 0);
    assert!(suspend_json["usage"]["magpie_estimated"].is_object());

    let bash_tc = tool_calls
        .iter()
        .find(|tc| tc["function"]["name"] == "Bash")
        .expect("Bash tool call");
    let bash_args: Value =
        serde_json::from_str(bash_tc["function"]["arguments"].as_str().unwrap()).unwrap();
    let clamped_ok = bash_args
        .get("run_in_background")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        || bash_args
            .get("timeout")
            .and_then(Value::as_u64)
            .unwrap_or(0)
            <= 120_000;
    assert!(
        clamped_ok,
        "C7: Bash 600s timeout must be guarded: {bash_args}"
    );

    let prompt_calls_before_replay = gw.driver.prompt_count();
    let replay_res = client
        .post(gw.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw.key))
        .header("x-session-id", "c5-chain")
        .json(&req1)
        .send()
        .await
        .unwrap();
    assert_eq!(replay_res.status().as_u16(), 200);
    let replay_json: Value = replay_res.json().await.unwrap();
    assert_eq!(
        replay_json["choices"][0]["message"]["tool_calls"],
        suspend_json["choices"][0]["message"]["tool_calls"]
    );
    assert_eq!(
        gw.driver.prompt_count(),
        prompt_calls_before_replay,
        "tool_replay must not re-invoke upstream driver.prompt"
    );

    let conflict_req = json!({
        "model": "claude-sonnet-4-6",
        "tools": tools,
        "messages": [
            { "role": "user", "content": "Read Cargo.toml and run cargo test." },
            {
                "role": "assistant",
                "content": Value::Null,
                "tool_calls": tool_calls
            }
        ]
    });
    let conflict_res = client
        .post(gw.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw.key))
        .header("x-session-id", "c5-chain")
        .json(&conflict_req)
        .send()
        .await
        .unwrap();
    assert_eq!(conflict_res.status().as_u16(), 409);

    let read_id = tool_calls
        .iter()
        .find(|tc| tc["function"]["name"] == "Read")
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();
    let bash_id = bash_tc["id"].as_str().unwrap().to_string();
    let huge_bash_out = (1..=450)
        .map(|i| format!("test case {i} ... ok (0.01s)"))
        .collect::<Vec<_>>()
        .join("\n");

    let resume_req = json!({
        "model": "claude-sonnet-4-6",
        "tools": tools,
        "messages": [
            { "role": "user", "content": "Read Cargo.toml and run cargo test." },
            {
                "role": "assistant",
                "content": Value::Null,
                "tool_calls": tool_calls
            },
            { "role": "tool", "tool_call_id": read_id, "content": "[workspace]\nresolver = \"2\"" },
            { "role": "tool", "tool_call_id": bash_id, "content": huge_bash_out }
        ]
    });
    let final_res = client
        .post(gw.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw.key))
        .header("x-session-id", "c5-chain")
        .json(&resume_req)
        .send()
        .await
        .unwrap();
    assert_eq!(final_res.status().as_u16(), 200);
    let final_json: Value = final_res.json().await.unwrap();
    assert_eq!(
        final_json["choices"][0]["message"]["content"],
        "Both tools analyzed."
    );

    let outputs = tool_outputs_received.lock().unwrap().clone();
    assert_eq!(outputs.len(), 2);
    assert!(outputs[1].len() <= 8192);
    let spill_receipt: Value = serde_json::from_str(&outputs[1]).expect("spill json receipt");
    assert_eq!(spill_receipt["status"], "spilled");
    assert!(Path::new(spill_receipt["output_file"].as_str().unwrap()).is_file());

    let u2 = &final_json["usage"];
    let p2 = u2["prompt_tokens"].as_u64().unwrap();
    let c2 = u2["prompt_tokens_details"]["cached_tokens"]
        .as_u64()
        .unwrap_or(0);
    let est_in = u2["magpie_estimated"]["prompt_tokens"]
        .as_u64()
        .unwrap_or(0);
    let def_in = u2["magpie_deferred"]["prompt_tokens"].as_u64().unwrap_or(0);
    let reconciled_in = (p2 - c2).saturating_sub(est_in) + def_in + c2;
    assert_eq!(
        reconciled_in,
        1_600 + 400,
        "C9: terminal dual-ledger usage must reconcile to exact upstream ground truth"
    );

    gw.stop().await;
}

#[tokio::test]
async fn c6_read_image_direct_and_fallback_interrupt_branches() {
    let png_data_url = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";

    let direct_content_seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let direct_seen_cl = direct_content_seen.clone();
    let direct_script: PromptScript = Arc::new(move |sess, _blocks, _on_update| {
        let direct_seen_cl = direct_seen_cl.clone();
        Box::pin(async move {
            let url = sess.mcp_url.unwrap();
            let tok = sess.mcp_token.unwrap();
            let (code, val) = call_internal_mcp(
                &url,
                &tok,
                json!({
                    "method": "tools/call",
                    "requestId": "img-call-1",
                    "conversationId": sess.session_id,
                    "name": "Read",
                    "arguments": { "file_path": "/workspace/diagram.png" }
                }),
            )
            .await;
            assert_eq!(code, 200);
            *direct_seen_cl.lock().unwrap() =
                val["content"].as_array().cloned().unwrap_or_default();
            Ok(PromptOutcome {
                response: "Inspected image directly.".into(),
                stop_reason: Some("end_turn".into()),
                usage: None,
                image_direct_supported: None,
            })
        })
    });

    let mut gw_direct = TestGateway::start(true, direct_script).await;
    let client = reqwest::Client::new();
    let tools = json!([{
        "type": "function",
        "function": { "name": "Read", "parameters": { "type": "object" } }
    }]);

    let s1: Value = client
        .post(gw_direct.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw_direct.key))
        .header("x-session-id", "c6-direct")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "tools": tools,
            "messages": [{ "role": "user", "content": "Inspect diagram.png" }]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tcalls = s1["choices"][0]["message"]["tool_calls"].clone();
    let call_id = tcalls[0]["id"].as_str().unwrap().to_string();

    let s2: Value = client
        .post(gw_direct.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw_direct.key))
        .header("x-session-id", "c6-direct")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "tools": tools,
            "messages": [
                { "role": "user", "content": "Inspect diagram.png" },
                { "role": "assistant", "content": Value::Null, "tool_calls": tcalls },
                { "role": "tool", "tool_call_id": call_id, "content": "Image file read." },
                {
                    "role": "user",
                    "content": [
                        { "type": "text", "text": "[Image from Read]" },
                        { "type": "image_url", "image_url": { "url": png_data_url } }
                    ]
                }
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        s2["choices"][0]["message"]["content"],
        "Inspected image directly."
    );
    assert!(
        direct_content_seen
            .lock()
            .unwrap()
            .iter()
            .any(|c| c["type"] == "image"),
        "image_direct=true must attach inline image block directly to MCP tool response"
    );
    let direct_logs = gw_direct.read_request_logs();
    assert!(
        direct_logs
            .iter()
            .any(|l| l["how"] == "tool_resume" && l["why"] == "tool-image")
    );
    gw_direct.stop().await;

    let call_round = Arc::new(AtomicUsize::new(0));
    let round_cl = call_round.clone();
    let fallback_script: PromptScript = Arc::new(move |sess, blocks, _on_update| {
        let round_cl = round_cl.clone();
        Box::pin(async move {
            let r = round_cl.fetch_add(1, Ordering::SeqCst);
            if r == 0 {
                let url = sess.mcp_url.unwrap();
                let tok = sess.mcp_token.unwrap();
                let _ = call_internal_mcp(
                    &url,
                    &tok,
                    json!({
                        "method": "tools/call",
                        "requestId": "img-call-fb",
                        "conversationId": sess.session_id,
                        "name": "Read",
                        "arguments": { "file_path": "/workspace/diagram.png" }
                    }),
                )
                .await;
                Ok(PromptOutcome {
                    response: String::new(),
                    stop_reason: Some("cancelled".into()),
                    usage: None,
                    image_direct_supported: None,
                })
            } else {
                let has_img = blocks
                    .iter()
                    .any(|b| matches!(b, PromptBlock::Image { .. }));
                assert!(
                    has_img,
                    "fallback tool_interrupt prompt must deliver inline PromptBlock::Image"
                );
                Ok(PromptOutcome {
                    response: "Inspected image via fallback interrupt.".into(),
                    stop_reason: Some("end_turn".into()),
                    usage: None,
                    image_direct_supported: None,
                })
            }
        })
    });

    let mut gw_fb = TestGateway::start(false, fallback_script).await;
    let fb1: Value = client
        .post(gw_fb.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw_fb.key))
        .header("x-session-id", "c6-fb")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "tools": tools,
            "messages": [{ "role": "user", "content": "Inspect diagram.png" }]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let fb_tcalls = fb1["choices"][0]["message"]["tool_calls"].clone();
    let fb_call_id = fb_tcalls[0]["id"].as_str().unwrap().to_string();

    let fb2: Value = client
        .post(gw_fb.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw_fb.key))
        .header("x-session-id", "c6-fb")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "tools": tools,
            "messages": [
                { "role": "user", "content": "Inspect diagram.png" },
                { "role": "assistant", "content": Value::Null, "tool_calls": fb_tcalls },
                { "role": "tool", "tool_call_id": fb_call_id, "content": "Image file read." },
                {
                    "role": "user",
                    "content": [
                        { "type": "text", "text": "[Image from Read]" },
                        { "type": "image_url", "image_url": { "url": png_data_url } }
                    ]
                }
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        fb2["choices"][0]["message"]["content"],
        "Inspected image via fallback interrupt."
    );
    let fb_logs = gw_fb.read_request_logs();
    assert!(
        fb_logs
            .iter()
            .any(|l| l["how"] == "tool_interrupt" && l["why"] == "tool-image"),
        "image_direct=false must classify as tool_interrupt with why=tool-image"
    );
    gw_fb.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e2e_cli_subcommands_and_real_acp_subprocess_with_mcp_stdio() {
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().to_path_buf();
    let bin = PathBuf::from(env!("CARGO_BIN_EXE_molten"));

    let gen_out = Command::new(&bin)
        .args([
            "set-key",
            "--dir",
            state_dir.to_str().unwrap(),
            "--generate-gateway-key",
        ])
        .output()
        .expect("run set-key --generate-gateway-key");
    assert!(gen_out.status.success());
    let loaded_after_gen =
        MoltenConfig::load_from_path(&state_dir.join("config.toml")).expect("generated config");
    assert!(loaded_after_gen.key.starts_with("molten_"));

    let mut api_key_child = Command::new(&bin)
        .args(["set-key", "--dir", state_dir.to_str().unwrap()])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn set-key stdin");
    api_key_child
        .stdin
        .take()
        .unwrap()
        .write_all(b"dummy_test_gemini_key_1234567890\n")
        .unwrap();
    let api_out = api_key_child.wait_with_output().unwrap();
    assert!(api_out.status.success());
    assert!(state_dir.join("api_key").is_file());

    let mut hook_child = Command::new(&bin)
        .arg("hook-gate")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn hook-gate");
    hook_child
        .stdin
        .take()
        .unwrap()
        .write_all(br#"{"toolCall":{"name":"run_command","args":{"CommandLine":"ls"}}}"#)
        .unwrap();
    let hook_out = hook_child.wait_with_output().unwrap();
    assert!(hook_out.status.success());
    let hook_dec: Value = serde_json::from_slice(&hook_out.stdout).expect("hook json");
    assert_eq!(hook_dec["decision"], "deny");

    let python_ok = Command::new("python3")
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success());
    if !python_ok {
        return;
    }

    let fake_acp_path = state_dir.join("fake_acp_driver.py");
    let fake_acp_script = r#"#!/usr/bin/env python3
import json, subprocess, sys

sessions = {}

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    msg = json.loads(line)
    rid = msg.get("id")
    method = msg.get("method")
    params = msg.get("params") or {}
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": rid, "result": {"protocolVersion": 1}})
    elif method == "session/new":
        sid = f"acp-real-{len(sessions) + 1}"
        sessions[sid] = params.get("mcpServers") or []
        send({
            "jsonrpc": "2.0",
            "id": rid,
            "result": {
                "sessionId": sid,
                "models": {"availableModels": [{"modelId": "gemini-2.5-pro-high", "name": "Gemini 2.5 Pro (High)"}]}
            }
        })
    elif method == "session/set_model":
        send({"jsonrpc": "2.0", "id": rid, "result": {}})
    elif method == "session/close":
        send({"jsonrpc": "2.0", "id": rid, "result": {"closed": True}})
    elif method == "session/prompt":
        sid = params.get("sessionId")
        mcps = sessions.get(sid) or []
        prompt_text = " ".join(b.get("text", "") for b in (params.get("prompt") or []) if b.get("type") == "text")
        answer = "ACP direct reply."
        if mcps and "USE_ECHO_TOOL" in prompt_text:
            spec = mcps[0]
            proc = subprocess.Popen(
                [spec["command"]] + spec["args"],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                text=True,
            )
            proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}}) + "\n")
            proc.stdin.flush()
            _ = json.loads(proc.stdout.readline())

            proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}) + "\n")
            proc.stdin.flush()
            _ = json.loads(proc.stdout.readline())

            proc.stdin.write(json.dumps({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "EchoTool",
                    "arguments": {"msg": "ping-loopback"},
                    "_meta": {"antigravity.google/conversation_id": sid}
                }
            }) + "\n")
            proc.stdin.flush()
            call_res = json.loads(proc.stdout.readline())
            tool_txt = call_res["result"]["content"][0]["text"]
            proc.stdin.close()
            proc.wait(timeout=5)
            answer = f"ACP echoed: {tool_txt}"

        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": sid,
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": answer}
                }
            }
        })
        send({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}})
"#;
    fs::write(&fake_acp_path, fake_acp_script).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&fake_acp_path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    let mut cfg = MoltenConfig {
        host: "127.0.0.1".into(),
        port: 0,
        key: loaded_after_gen.key.clone(),
        min_interval_ms: 0,
        jitter_ms: 0,
        upstream: "acp".into(),
        ..Default::default()
    };
    cfg.acp.bin = fake_acp_path.to_string_lossy().to_string();
    cfg.acp.profile = Some(molten_core::config::AcpProfile::Generic);
    cfg.acp.args = Vec::new();
    cfg.acp.mcp_only = true;
    cfg.acp.mcp_ready_wait_ms = Some(0);

    let (mut running, _) = start_server(
        cfg.clone(),
        state_dir.clone(),
        bin.clone(),
        std::collections::HashMap::new(),
    )
    .await
    .expect("start_server with fake ACP");

    assert!(
        state_dir.join("workspace/.agents/hooks.json").is_file(),
        "mcp_only=true must generate PreToolUse hooks.json"
    );

    cfg.port = running.addr.port();
    let live_cfg_path = state_dir.join("live.toml");
    fs::write(&live_cfg_path, toml::to_string_pretty(&cfg).unwrap()).unwrap();

    let doc_out = Command::new(&bin)
        .args([
            "doctor",
            "--dir",
            state_dir.to_str().unwrap(),
            "--config",
            live_cfg_path.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run doctor --json");
    assert!(doc_out.status.success());
    let doc_json: Value = serde_json::from_slice(&doc_out.stdout).unwrap();
    assert_eq!(doc_json["ok"], true);

    let st_out = Command::new(&bin)
        .args([
            "status",
            "--dir",
            state_dir.to_str().unwrap(),
            "--config",
            live_cfg_path.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run status --json");
    assert!(st_out.status.success());
    let st_json: Value = serde_json::from_slice(&st_out.stdout).unwrap();
    assert_eq!(st_json["server"], "running");

    let client = reqwest::Client::new();
    let anth_url = format!("http://{}/v1/messages", running.addr);
    let anth_tools = json!([{
        "name": "EchoTool",
        "description": "Echo message back",
        "input_schema": { "type": "object", "properties": { "msg": { "type": "string" } } }
    }]);

    let leg1: Value = client
        .post(&anth_url)
        .header("x-api-key", &cfg.key)
        .json(&json!({
            "model": "gemini-2.5-pro",
            "max_tokens": 1024,
            "tools": anth_tools,
            "messages": [{ "role": "user", "content": "Please USE_ECHO_TOOL now." }]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(leg1["stop_reason"], "tool_use");
    let tool_use = leg1["content"]
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["type"] == "tool_use")
        .expect("tool_use block");
    let tool_use_id = tool_use["id"].as_str().unwrap().to_string();
    assert_eq!(tool_use["name"], "EchoTool");

    let leg2: Value = client
        .post(&anth_url)
        .header("x-api-key", &cfg.key)
        .json(&json!({
            "model": "gemini-2.5-pro",
            "max_tokens": 1024,
            "tools": anth_tools,
            "messages": [
                { "role": "user", "content": "Please USE_ECHO_TOOL now." },
                { "role": "assistant", "content": leg1["content"] },
                {
                    "role": "user",
                    "content": [{
                        "type": "tool_result",
                        "tool_use_id": tool_use_id,
                        "content": "pong-from-downstream-client"
                    }]
                }
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(leg2["stop_reason"], "end_turn");
    assert_eq!(
        leg2["content"][0]["text"],
        "ACP echoed: pong-from-downstream-client"
    );

    running.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c10_dual_backend_coexistence_and_dsh_acp_mock_acceptance() {
    let python_ok = Command::new("python3")
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success());
    if !python_ok {
        return;
    }

    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().to_path_buf();
    let bin = PathBuf::from(env!("CARGO_BIN_EXE_molten"));

    let fake_agy_path = state_dir.join("fake_agy_acp.py");
    let fake_agy_script = r#"#!/usr/bin/env python3
import json, sys

sessions = {}

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    msg = json.loads(line)
    rid = msg.get("id")
    method = msg.get("method")
    params = msg.get("params") or {}
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": rid, "result": {"protocolVersion": 1}})
    elif method == "session/new":
        sid = f"agy-sess-{len(sessions) + 1}"
        sessions[sid] = {"model": "gemini-2.5-pro-high"}
        send({
            "jsonrpc": "2.0",
            "id": rid,
            "result": {
                "sessionId": sid,
                "models": {
                    "availableModels": [
                        {"modelId": "gemini-2.5-pro-high", "name": "Gemini 2.5 Pro (High)"}
                    ]
                }
            }
        })
    elif method == "session/set_model":
        sid = params.get("sessionId")
        if sid in sessions:
            sessions[sid]["model"] = params.get("modelId") or "gemini-2.5-pro-high"
        send({"jsonrpc": "2.0", "id": rid, "result": {}})
    elif method == "session/close":
        send({"jsonrpc": "2.0", "id": rid, "result": {"closed": True}})
    elif method == "session/prompt":
        sid = params.get("sessionId")
        txt = " ".join(b.get("text", "") for b in (params.get("prompt") or []) if b.get("type") == "text")
        reply = f"AGY handled: {txt.strip()}"
        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": sid,
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": reply}
                }
            }
        })
        send({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}})
"#;
    fs::write(&fake_agy_path, fake_agy_script).unwrap();

    let fake_dsh_path = state_dir.join("fake_dsh_cli.py");
    let fake_dsh_script = r#"#!/usr/bin/env python3
import json, os, subprocess, sys

argv = sys.argv[1:]
if len(argv) < 4 or argv[0] != "--profile" or argv[1] != "acp" or argv[2] != "--patch":
    sys.stderr.write(f"unexpected dsh argv: {argv}\n")
    sys.exit(2)
patch_file = argv[3]
with open(patch_file, "r", encoding="utf-8") as f:
    patch_text = f.read()
if "- id: tool-bash\n  disabled: true" not in patch_text:
    sys.stderr.write("dsh patch missing tool-bash disable\n")
    sys.exit(3)

sessions = {}

def build_config_options(cur_model, cur_effort):
    return [
        {
            "id": "model",
            "name": "Model",
            "category": "model",
            "type": "select",
            "currentValue": cur_model,
            "options": [
                {
                    "group": "deepseek-official",
                    "name": "deepseek-official",
                    "options": [
                        {
                            "value": json.dumps(["deepseek-official", "deepseek-flash"]),
                            "name": "deepseek-flash"
                        },
                        {
                            "value": json.dumps(["deepseek-official", "deepseek-v4-pro"]),
                            "name": "deepseek-v4-pro"
                        }
                    ]
                },
                {
                    "group": "magpie",
                    "name": "magpie",
                    "options": [
                        {
                            "value": json.dumps(["magpie", "gembridge/gemini-4-neon"]),
                            "name": "gembridge/gemini-4-neon"
                        }
                    ]
                },
                {
                    "group": "magpie-anthropic",
                    "name": "magpie-anthropic",
                    "options": [
                        {
                            "value": json.dumps(["magpie-anthropic", "molten/claude-opus-5-5"]),
                            "name": "molten/claude-opus-5-5"
                        }
                    ]
                }
            ]
        },
        {
            "id": "reasoning_effort",
            "name": "Thinking",
            "category": "thought_level",
            "type": "select",
            "currentValue": cur_effort,
            "options": [
                {"value": "off", "name": "Off"},
                {"value": "low", "name": "Low"},
                {"value": "high", "name": "High"},
                {"value": "max", "name": "Max"}
            ]
        }
    ]

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    msg = json.loads(line)
    rid = msg.get("id")
    method = msg.get("method")
    params = msg.get("params") or {}
    if method == "initialize":
        send({
            "jsonrpc": "2.0",
            "id": rid,
            "result": {
                "protocolVersion": 1,
                "agentInfo": {"name": "dsh-acp", "version": "0.1.0"},
                "agentCapabilities": {
                    "loadSession": True,
                    "mcpCapabilities": {"http": True, "sse": True},
                    "promptCapabilities": {"image": True, "embeddedContext": True},
                    "sessionCapabilities": {"resume": {}, "list": {}}
                }
            }
        })
    elif method == "session/new":
        sid = f"dsh-sess-{len(sessions) + 1}"
        cur_m = json.dumps(["deepseek-official", "deepseek-flash"])
        cur_e = "high"
        sessions[sid] = {
            "mcp": params.get("mcpServers") or [],
            "cwd": params.get("cwd") or "",
            "model": cur_m,
            "effort": cur_e,
        }
        send({
            "jsonrpc": "2.0",
            "id": rid,
            "result": {
                "sessionId": sid,
                "configOptions": build_config_options(cur_m, cur_e)
            }
        })
    elif method == "session/resume":
        sid = params.get("sessionId")
        cwd = params.get("cwd") or ""
        if not cwd:
            send({"jsonrpc": "2.0", "id": rid, "error": {"code": -32602, "message": "cwd required"}})
            continue
        st = sessions.setdefault(sid, {
            "mcp": params.get("mcpServers") or [],
            "cwd": cwd,
            "model": json.dumps(["deepseek-official", "deepseek-flash"]),
            "effort": "high",
        })
        if params.get("mcpServers"):
            st["mcp"] = params.get("mcpServers")
        send({
            "jsonrpc": "2.0",
            "id": rid,
            "result": {
                "sessionId": sid,
                "configOptions": build_config_options(st["model"], st["effort"])
            }
        })
    elif method == "session/set_config_option":
        sid = params.get("sessionId")
        cid = params.get("configId")
        val = params.get("value")
        st = sessions[sid]
        if cid == "model":
            st["model"] = val
        elif cid == "reasoning_effort":
            st["effort"] = val
        send({
            "jsonrpc": "2.0",
            "id": rid,
            "result": {
                "configOptions": build_config_options(st["model"], st["effort"])
            }
        })
    elif method == "session/list":
        items = [{"sessionId": k, "cwd": v["cwd"]} for k, v in sessions.items()]
        send({"jsonrpc": "2.0", "id": rid, "result": {"sessions": items}})
    elif method == "session/close":
        send({"jsonrpc": "2.0", "id": rid, "result": {}})
    elif method == "session/prompt":
        sid = params.get("sessionId")
        st = sessions[sid]
        mcps = st.get("mcp") or []
        prompt_text = " ".join(b.get("text", "") for b in (params.get("prompt") or []) if b.get("type") == "text")
        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": sid,
                "update": {
                    "sessionUpdate": "agent_thought_chunk",
                    "content": {"type": "text", "text": "Analyzing request in dsh."}
                }
            }
        })
        if mcps and "DSH_USE_ECHO" in prompt_text:
            send({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {
                        "sessionUpdate": "tool_call",
                        "toolCallId": "dsh_tc_1",
                        "title": "mcp__local_mcp__EchoTool",
                        "kind": "other",
                        "status": "in_progress",
                        "rawInput": {"msg": "dsh-ping"}
                    }
                }
            })
            spec = mcps[0]
            child_env = os.environ.copy()
            for item in (spec.get("env") or []):
                if isinstance(item, dict) and "name" in item and "value" in item:
                    child_env[item["name"]] = item["value"]
            proc = subprocess.Popen(
                [spec["command"]] + spec["args"],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                env=child_env,
                text=True,
            )
            proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}}) + "\n")
            proc.stdin.flush()
            init_res = json.loads(proc.stdout.readline())
            assert init_res["result"]["capabilities"]["tools"]["listChanged"] is True

            proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "ping", "params": {}}) + "\n")
            proc.stdin.flush()
            ping_res = json.loads(proc.stdout.readline())
            assert ping_res["result"] == {}

            proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": {}}) + "\n")
            proc.stdin.flush()
            _ = json.loads(proc.stdout.readline())

            proc.stdin.write(json.dumps({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "EchoTool",
                    "arguments": {"msg": "dsh-ping"}
                }
            }) + "\n")
            proc.stdin.flush()
            call_res = json.loads(proc.stdout.readline())
            tool_txt = call_res["result"]["content"][0]["text"]
            proc.stdin.close()
            proc.wait(timeout=5)
            send({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": "dsh_tc_1",
                        "status": "completed"
                    }
                }
            })
            answer = f"DSH echoed: {tool_txt}"
        else:
            parsed_m = json.loads(st["model"])[1]
            answer = f"DSH[{parsed_m}/{st['effort']}] saw: {prompt_text.strip()}"

        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": sid,
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": answer}
                }
            }
        })
        send({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}})
"#;
    fs::write(&fake_dsh_path, fake_dsh_script).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&fake_agy_path, fs::Permissions::from_mode(0o755)).unwrap();
        fs::set_permissions(&fake_dsh_path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    let mut cfg = MoltenConfig {
        host: "127.0.0.1".into(),
        port: 0,
        key: "molten_test_dual_backend_key_999".into(),
        min_interval_ms: 0,
        jitter_ms: 0,
        upstream: "acp".into(),
        ..Default::default()
    };
    cfg.acp.bin = fake_agy_path.to_string_lossy().to_string();
    cfg.acp.profile = Some(molten_core::config::AcpProfile::Generic);
    cfg.acp.args = Vec::new();
    cfg.acp.mcp_only = true;
    cfg.acp.mcp_ready_wait_ms = Some(0);

    cfg.dsh.enabled = true;
    cfg.dsh.bin = "python3".into();
    cfg.dsh.entry_script = Some(fake_dsh_path.to_string_lossy().to_string());
    cfg.dsh.mcp_only = true;
    cfg.dsh.mcp_ready_wait_ms = Some(0);
    cfg.dsh.exclude_providers = vec!["magpie".into()];

    let (mut running, _) = start_server(
        cfg.clone(),
        state_dir.clone(),
        bin.clone(),
        std::collections::HashMap::new(),
    )
    .await
    .expect("start_server with dual backends acp + dsh");

    assert!(
        state_dir.join("dsh-molten.patch.yml").is_file(),
        "dsh-molten.patch.yml must be created for secondary dsh backend"
    );
    assert!(
        state_dir.join("workspace/.agents/hooks.json").is_file()
            && state_dir.join("workspace/hooks.json").is_file(),
        "mcp_only=true must write both .agents/hooks.json and workspace/hooks.json"
    );

    cfg.port = running.addr.port();
    let live_cfg_path = state_dir.join("dual_live.toml");
    fs::write(&live_cfg_path, toml::to_string_pretty(&cfg).unwrap()).unwrap();

    let doc_out = Command::new(&bin)
        .args([
            "doctor",
            "--dir",
            state_dir.to_str().unwrap(),
            "--config",
            live_cfg_path.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run doctor --json for dual backend");
    assert!(doc_out.status.success());
    let doc_json: Value = serde_json::from_slice(&doc_out.stdout).unwrap();
    assert_eq!(doc_json["ok"], true);
    let check_names: Vec<&str> = doc_json["checks"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|c| c["name"].as_str())
        .collect();
    assert!(check_names.contains(&"upstream_acp"));
    assert!(check_names.contains(&"secondary_dsh"));

    let client = reqwest::Client::new();
    let base_url = format!("http://{}", running.addr);

    let health: Value = client
        .get(format!("{base_url}/health"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["ok"], true);
    let backends: Vec<&str> = health["backends"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|b| b["id"].as_str())
        .collect();
    assert_eq!(backends, vec!["acp", "dsh"]);

    let models_res: Value = client
        .get(format!("{base_url}/v1/models"))
        .bearer_auth(&cfg.key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let model_items = models_res["data"].as_array().unwrap();
    let model_ids: Vec<&str> = model_items
        .iter()
        .filter_map(|m| m["id"].as_str())
        .collect();
    assert!(
        model_ids.contains(&"gemini-2.5-pro"),
        "expected acp model in /v1/models, got {model_ids:?}"
    );
    assert!(
        model_ids.contains(&"deepseek-flash") && model_ids.contains(&"deepseek-v4-pro"),
        "expected dsh models in /v1/models, got {model_ids:?}"
    );
    assert!(
        !model_ids
            .iter()
            .any(|id| id.contains("gembridge") || id.starts_with("molten/")),
        "exclude_providers=['magpie'] must strip magpie & magpie-anthropic self-loop models from dsh catalog: {model_ids:?}"
    );
    let ds_entry = model_items
        .iter()
        .find(|m| m["id"] == "deepseek-flash")
        .unwrap();
    assert_eq!(ds_entry["owned_by"], "deepseek");

    // 1. DSH loopback MCP tool call round-trip WITHOUT _meta + plumbing filter check
    let chat_url = format!("{base_url}/v1/chat/completions");
    let chat_tools = json!([{
        "type": "function",
        "function": {
            "name": "EchoTool",
            "description": "Echo msg",
            "parameters": { "type": "object", "properties": { "msg": { "type": "string" } } }
        }
    }]);
    let dsh_leg1: Value = client
        .post(&chat_url)
        .bearer_auth(&cfg.key)
        .header("x-session-id", "dsh-tool-sess")
        .json(&json!({
            "model": "deepseek-flash",
            "tools": chat_tools,
            "messages": [{ "role": "user", "content": "Run DSH_USE_ECHO right now." }]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dsh_leg1["choices"][0]["finish_reason"], "tool_calls");
    let reasoning1 = dsh_leg1["choices"][0]["message"]["reasoning_content"]
        .as_str()
        .unwrap_or("");
    assert!(
        !reasoning1.contains("mcp__local_mcp__"),
        "dsh tool_call title must not leak mcp__local_mcp__ into reasoning_content: {reasoning1}"
    );
    let tc = &dsh_leg1["choices"][0]["message"]["tool_calls"][0];
    assert_eq!(tc["function"]["name"], "EchoTool");
    let tc_id = tc["id"].as_str().unwrap().to_string();

    let dsh_leg2: Value = client
        .post(&chat_url)
        .bearer_auth(&cfg.key)
        .header("x-session-id", "dsh-tool-sess")
        .json(&json!({
            "model": "deepseek-flash",
            "tools": chat_tools,
            "messages": [
                { "role": "user", "content": "Run DSH_USE_ECHO right now." },
                dsh_leg1["choices"][0]["message"],
                {
                    "role": "tool",
                    "tool_call_id": tc_id,
                    "content": "pong-from-dsh-client"
                }
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dsh_leg2["choices"][0]["finish_reason"], "stop");
    assert_eq!(
        dsh_leg2["choices"][0]["message"]["content"],
        "DSH echoed: pong-from-dsh-client"
    );

    // 2. Concurrent execution across acp and dsh (explicit backend/model-effort selector)
    let fut_acp = client
        .post(&chat_url)
        .bearer_auth(&cfg.key)
        .header("x-session-id", "conc-acp")
        .json(&json!({
            "model": "acp/gemini-2.5-pro",
            "messages": [{ "role": "user", "content": "Ping primary ACP." }]
        }))
        .send();
    let fut_dsh = client
        .post(&chat_url)
        .bearer_auth(&cfg.key)
        .header("x-session-id", "conc-dsh")
        .json(&json!({
            "model": "dsh/deepseek-v4-pro-max",
            "messages": [{ "role": "user", "content": "Ping secondary DSH." }]
        }))
        .send();
    let (res_acp, res_dsh) = tokio::join!(fut_acp, fut_dsh);
    let body_acp: Value = res_acp.unwrap().json().await.unwrap();
    let body_dsh: Value = res_dsh.unwrap().json().await.unwrap();
    assert!(
        body_acp["choices"][0]["message"]["content"]
            .as_str()
            .unwrap()
            .contains("AGY handled:")
    );
    assert!(
        body_dsh["choices"][0]["message"]["content"]
            .as_str()
            .unwrap()
            .contains("DSH[deepseek-v4-pro/max]"),
        "expected dsh model+effort switch via session/set_config_option, got {body_dsh}"
    );

    // 3. Mid-session cross-backend switch (acp -> dsh) on the same X-Session-Id
    let sw1: Value = client
        .post(&chat_url)
        .bearer_auth(&cfg.key)
        .header("x-session-id", "cross-backend-sess")
        .json(&json!({
            "model": "gemini-2.5-pro",
            "messages": [{ "role": "user", "content": "Remember token ALPHA-739." }]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let sw1_reply = sw1["choices"][0]["message"]["content"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(sw1_reply.contains("AGY handled:"));

    let sw2: Value = client
        .post(&chat_url)
        .bearer_auth(&cfg.key)
        .header("x-session-id", "cross-backend-sess")
        .json(&json!({
            "model": "deepseek-flash",
            "messages": [
                { "role": "user", "content": "Remember token ALPHA-739." },
                { "role": "assistant", "content": sw1_reply },
                { "role": "user", "content": "Confirm migrated history." }
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let sw2_reply = sw2["choices"][0]["message"]["content"].as_str().unwrap();
    assert!(
        sw2_reply.contains("DSH[deepseek-flash/") && sw2_reply.contains("ALPHA-739"),
        "cross-backend switch must replay full history onto dsh: {sw2_reply}"
    );

    let req_log =
        fs::read_to_string(state_dir.join("requests.jsonl")).expect("read requests.jsonl");
    let log_entries: Vec<Value> = req_log
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(
        log_entries
            .iter()
            .any(|e| e["why"] == "backend-switch" && e["backend"] == "dsh"),
        "requests.jsonl must record why='backend-switch' with backend='dsh': {log_entries:?}"
    );

    running.stop().await;
}

#[tokio::test]
async fn distributed_plane_executes_c_tools_and_suspends_client_ui_tools_to_a() {
    use molten_core::planes::{ExecutionPlaneSpec, PlaneEndpointSpec};
    use molten_core::ssh_auth::SshAuthVerifier;
    use molten_server::mcp_serve::{
        McpServeBackend, McpServeState, McpServeToolResult, mcp_serve_router,
    };
    use std::future::Future;
    use std::pin::Pin;

    struct RemoteGpuMcpBackend {
        calls: Arc<Mutex<Vec<(String, Value)>>>,
    }

    impl McpServeBackend for RemoteGpuMcpBackend {
        fn list_tools(
            &self,
        ) -> Pin<Box<dyn Future<Output = Result<Vec<Value>, String>> + Send + '_>> {
            Box::pin(async {
                Ok(vec![
                    json!({
                        "name": "Read",
                        "description": "Read file on remote GPU plane",
                        "inputSchema": {
                            "type": "object",
                            "additionalProperties": false,
                            "properties": { "file_path": { "type": "string" } },
                            "required": ["file_path"]
                        }
                    }),
                    json!({
                        "name": "Edit",
                        "description": "Edit file on remote GPU plane",
                        "inputSchema": {
                            "type": "object",
                            "additionalProperties": false,
                            "properties": {
                                "file_path": { "type": "string" },
                                "old_string": { "type": "string" },
                                "new_string": { "type": "string" }
                            },
                            "required": ["file_path", "old_string", "new_string"]
                        }
                    }),
                ])
            })
        }

        fn call_tool(
            &self,
            name: String,
            arguments: Value,
        ) -> Pin<Box<dyn Future<Output = McpServeToolResult> + Send + '_>> {
            let calls = Arc::clone(&self.calls);
            Box::pin(async move {
                calls
                    .lock()
                    .unwrap()
                    .push((name.clone(), arguments.clone()));
                if arguments.get("_molten_plane").is_some() || arguments.get("workdir").is_some() {
                    return McpServeToolResult {
                        content: vec![json!({ "type": "text", "text": "polluted args on C" })],
                        is_error: true,
                    };
                }
                match name.as_str() {
                    "Read" => McpServeToolResult {
                        content: vec![json!({ "type": "text", "text": "version = \"0.9.0\"" })],
                        is_error: false,
                    },
                    "Edit" => McpServeToolResult {
                        content: vec![
                            json!({ "type": "text", "text": "Edited Cargo.toml on gpu_linux" }),
                        ],
                        is_error: false,
                    },
                    other => McpServeToolResult {
                        content: vec![
                            json!({ "type": "text", "text": format!("unknown tool on C: {other}") }),
                        ],
                        is_error: true,
                    },
                }
            })
        }
    }

    let tmp_c = tempdir().expect("tempdir c");
    let c_calls: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
    let c_state = Arc::new(McpServeState {
        path: "/mcp".to_string(),
        static_key: String::new(),
        allow_open_loopback: true,
        ssh_auth: Arc::new(SshAuthVerifier::new(
            tmp_c.path().to_path_buf(),
            None,
            Vec::new(),
            3600,
            false,
            String::new(),
        )),
        backend: Arc::new(RemoteGpuMcpBackend {
            calls: Arc::clone(&c_calls),
        }),
    });
    let c_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind c");
    let c_addr = c_listener.local_addr().expect("c addr");
    let c_server = tokio::spawn(async move {
        let _ = axum::serve(
            c_listener,
            mcp_serve_router(c_state).into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });

    let script: PromptScript = Arc::new(move |sess, _blocks, on_update| {
        Box::pin(async move {
            let url = sess.mcp_url.expect("mcp_url");
            let tok = sess.mcp_token.expect("mcp_token");

            let (st_r, read_val) = call_internal_mcp(
                &url,
                &tok,
                json!({
                    "method": "tools/call",
                    "requestId": "req-c-read",
                    "conversationId": sess.session_id,
                    "name": "Read",
                    "arguments": { "file_path": "Cargo.toml" }
                }),
            )
            .await;
            assert_eq!(st_r, 200);
            assert_eq!(read_val["isError"], json!(false));
            assert_eq!(read_val["content"][0]["text"], json!("version = \"0.9.0\""));

            let (st_ask, ask_val) = call_internal_mcp(
                &url,
                &tok,
                json!({
                    "method": "tools/call",
                    "requestId": "req-a-ask",
                    "conversationId": sess.session_id,
                    "name": "AskUserQuestion",
                    "arguments": { "question": "Which version should we bump to?" }
                }),
            )
            .await;
            assert_eq!(st_ask, 200);
            assert_eq!(ask_val["isError"], json!(false));
            let chosen_tag = ask_val["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .trim()
                .to_string();

            let (st_e, edit_val) = call_internal_mcp(
                &url,
                &tok,
                json!({
                    "method": "tools/call",
                    "requestId": "req-c-edit",
                    "conversationId": sess.session_id,
                    "name": "Edit",
                    "arguments": {
                        "file_path": "Cargo.toml",
                        "old_string": "0.9.0",
                        "new_string": chosen_tag
                    }
                }),
            )
            .await;
            assert_eq!(st_e, 200);
            assert_eq!(edit_val["isError"], json!(false));

            let reply = format!("Updated Cargo.toml on gpu_linux to {chosen_tag}");
            on_update(json!({
                "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": reply }
            }));
            Ok(PromptOutcome {
                response: reply,
                stop_reason: Some("end_turn".into()),
                usage: None,
                image_direct_supported: None,
            })
        })
    });

    let tmp_b = tempdir().expect("tempdir b");
    let state_dir = tmp_b.path().to_path_buf();
    let key = "molten_test_distributed_abc_key".to_string();
    let mut cfg = MoltenConfig {
        host: "127.0.0.1".into(),
        port: 0,
        key: key.clone(),
        min_interval_ms: 0,
        jitter_ms: 0,
        upstream: "claude-code".into(),
        default_plane: Some("gpu_linux".into()),
        execution_planes: vec![ExecutionPlaneSpec {
            id: "gpu_linux".into(),
            description: "Remote GPU host".into(),
            params: serde_json::Map::new(),
            inject_plane_key: true,
        }],
        plane_endpoints: vec![PlaneEndpointSpec {
            plane_id: "gpu_linux".into(),
            mcp_url: format!("http://{c_addr}/mcp"),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: None,
        }],
        ..Default::default()
    };
    cfg.features.multi_plane = true;
    cfg.features.distributed_fabric = true;

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind b");
    let b_addr = listener.local_addr().expect("b addr");
    cfg.port = b_addr.port();

    let logger = Arc::new(RequestLogger::new(&state_dir));
    let task_ledger = Arc::new(TaskLedger::new(&state_dir));
    let book = Arc::new(BranchBook::new(&state_dir));
    let context_store = Arc::new(ContextStore::new(
        &state_dir,
        Some(3_600_000),
        Some(50),
        Some(32 * 1024 * 1024),
    ));
    let trace_recorder = Arc::new(TraceRecorder::from_acp_config(&cfg.acp, &state_dir));
    let mcp_pool = McpPoolManager::new(
        McpPoolManagerConfig {
            dir: state_dir.clone(),
            exe_path: PathBuf::from(env!("CARGO_BIN_EXE_molten")),
            max_live_mcp_sessions: 16,
            mcp_ready_wait_ms: 0,
            mcp_ready_retries: 0,
            mcp_shutdown_timeout_ms: 200,
            mcp_notify_timeout_ms: 1_000,
            compaction_max_block_reads: 8,
            safe_shutdown: true,
        },
        logger.clone(),
        task_ledger.clone(),
        context_store.clone(),
        book.clone(),
    );
    mcp_pool.set_port(b_addr.port());

    let driver = MockHarnessDriver::new(false, script);
    let dyn_driver: Arc<dyn ReasoningDriver> = driver;
    let engine = TurnEngine::new(
        cfg,
        state_dir,
        Some(dyn_driver),
        None,
        book,
        task_ledger,
        context_store,
        Some(mcp_pool),
        trace_recorder,
        logger,
    );
    engine.ensure_driver_ready().await.expect("driver ready");
    let router = build_router(engine.clone());
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let b_server = tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            router.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(async move {
            let _ = shutdown_rx.await;
        })
        .await;
    });

    let a_tools = json!([
        {
            "type": "function",
            "function": {
                "name": "Read",
                "parameters": {
                    "type": "object",
                    "properties": { "file_path": { "type": "string" } },
                    "required": ["file_path"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "Edit",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "file_path": { "type": "string" },
                        "old_string": { "type": "string" },
                        "new_string": { "type": "string" }
                    },
                    "required": ["file_path", "old_string", "new_string"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "AskUserQuestion",
                "parameters": {
                    "type": "object",
                    "properties": { "question": { "type": "string" } },
                    "required": ["question"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "ExitPlanMode",
                "parameters": {
                    "type": "object",
                    "properties": { "plan": { "type": "string" } }
                }
            }
        }
    ]);

    let client = reqwest::Client::new();
    let chat_url = format!("http://{b_addr}/v1/chat/completions");

    let leg1_resp = client
        .post(&chat_url)
        .bearer_auth(&key)
        .header("x-session-id", "abc-distributed-guard-sess")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "tools": a_tools,
            "messages": [{ "role": "user", "content": "Inspect Cargo.toml, ask me for version, then bump it." }]
        }))
        .send()
        .await
        .expect("leg1 send");
    assert_eq!(leg1_resp.status().as_u16(), 200);
    let leg1: Value = leg1_resp.json().await.expect("leg1 json");
    assert_eq!(leg1["choices"][0]["finish_reason"], "tool_calls");
    let tcalls = leg1["choices"][0]["message"]["tool_calls"]
        .as_array()
        .expect("tool_calls");
    assert_eq!(tcalls.len(), 1);
    assert_eq!(tcalls[0]["function"]["name"], "AskUserQuestion");
    let ask_args: Value =
        serde_json::from_str(tcalls[0]["function"]["arguments"].as_str().unwrap())
            .expect("parse ask args");
    assert_eq!(
        ask_args,
        json!({ "question": "Which version should we bump to?" }),
        "AskUserQuestion arguments returned to A must not contain _molten_plane"
    );

    let tc_id = tcalls[0]["id"].as_str().unwrap().to_string();
    let leg2_resp = client
        .post(&chat_url)
        .bearer_auth(&key)
        .header("x-session-id", "abc-distributed-guard-sess")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "tools": a_tools,
            "messages": [
                { "role": "user", "content": "Inspect Cargo.toml, ask me for version, then bump it." },
                leg1["choices"][0]["message"],
                { "role": "tool", "tool_call_id": tc_id, "content": "2.0.0" }
            ]
        }))
        .send()
        .await
        .expect("leg2 send");
    assert_eq!(leg2_resp.status().as_u16(), 200);
    let leg2: Value = leg2_resp.json().await.expect("leg2 json");
    assert_eq!(leg2["choices"][0]["finish_reason"], "stop");
    assert_eq!(
        leg2["choices"][0]["message"]["content"],
        json!("Updated Cargo.toml on gpu_linux to 2.0.0")
    );

    let recorded_on_c = c_calls.lock().unwrap().clone();
    assert_eq!(
        recorded_on_c.len(),
        2,
        "Only Read and Edit must hit C; AskUserQuestion must never hit C: {recorded_on_c:?}"
    );
    assert_eq!(recorded_on_c[0].0, "Read");
    assert_eq!(recorded_on_c[1].0, "Edit");
    assert_eq!(recorded_on_c[1].1["new_string"], json!("2.0.0"));

    engine.shutdown("test_end").await;
    let _ = shutdown_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), b_server).await;
    c_server.abort();
}
