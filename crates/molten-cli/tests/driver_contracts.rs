use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::Request;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use molten_core::config::MoltenConfig;
use molten_drivers::DriverError;
use molten_drivers::gemini_api::{GeminiApiClient, convert_openai_to_gemini, extract_gemini_chunk};
use serde_json::{Value, json};

#[cfg(unix)]
#[tokio::test]
async fn driver_contract_claude_code() {
    use std::collections::HashMap;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::process::Command;

    use molten_core::config::UpstreamKind;
    use molten_core::history::PromptBlock;
    use molten_drivers::ReasoningDriver;
    use molten_drivers::SessionOpenOptions;
    use molten_drivers::claude_code::ClaudeCodeHarnessDriver;
    use tempfile::tempdir;

    if !Command::new("python3")
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success())
    {
        return;
    }

    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().to_path_buf();
    let cwd = state_dir.join("workspace");
    fs::create_dir_all(&cwd).expect("mkdir workspace");
    let log_path = state_dir.join("claude_calls.jsonl");
    let script_path = state_dir.join("fake_claude.py");
    let script = r#"#!/usr/bin/env python3
import json, os, sys

log_path = os.environ["FAKE_CLAUDE_LOG"]
argv = sys.argv[1:]
prompt = sys.stdin.read()
with open(log_path, "a", encoding="utf-8") as f:
    f.write(json.dumps({"argv": argv, "prompt": prompt}) + "\n")

if "--tools" not in argv or "--strict-mcp-config" not in argv or "--mcp-config" not in argv:
    sys.stderr.write("missing native tool lockdown flags\n")
    sys.exit(2)
if argv[argv.index("--tools") + 1] != "":
    sys.stderr.write("native tools were not disabled\n")
    sys.exit(2)

def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

emit({"type": "stream_event", "event": {"delta": {"type": "thinking_delta", "thinking": "Checking workspace."}}})
emit({"type": "stream_event", "event": {"delta": {"type": "text_delta", "text": "Hello "}}})
emit({"type": "assistant", "message": {"content": [{"type": "text", "text": "Hello world"}]}})
emit({"type": "result", "result": "Hello world", "usage": {"input_tokens": 12, "cache_read_input_tokens": 3, "output_tokens": 5, "thinking_tokens": 2}})
"#;
    fs::write(&script_path, script).expect("write fake claude script");
    let mut perms = fs::metadata(&script_path).expect("meta").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&script_path, perms).expect("chmod fake claude script");

    let cfg = MoltenConfig {
        upstream: "claude-code".into(),
        claude: molten_core::config::ClaudeDriverConfig {
            bin: script_path.to_string_lossy().to_string(),
            disable_native_tools: true,
            strict_mcp: true,
            models: vec!["claude-sonnet-4-6".into()],
            ..Default::default()
        },
        ..Default::default()
    };
    let extra_env = HashMap::from([(
        "FAKE_CLAUDE_LOG".to_string(),
        log_path.to_string_lossy().to_string(),
    )]);
    let driver = ClaudeCodeHarnessDriver::new(&cfg, &cfg.claude, state_dir.clone(), cwd, extra_env);
    assert_eq!(driver.kind(), UpstreamKind::ClaudeCode);
    assert_eq!(driver.display_name(), "claude-code");
    let models = driver.list_models().await.expect("list_models");
    assert_eq!(models.len(), 1);
    assert_eq!(models[0].id, "claude-sonnet-4-6");

    let opened = driver
        .new_session(SessionOpenOptions {
            mcp_servers: vec![json!({
                "name": "local_mcp",
                "command": "/bin/echo",
                "args": []
            })],
            timeout_ms: 5_000,
            ..Default::default()
        })
        .await
        .expect("new_session");
    assert!(!opened.session_id.is_empty());
    let mcp_config_path = state_dir
        .join("claude-mcp")
        .join(format!("mcp-{}.json", opened.session_id));
    assert!(
        mcp_config_path.is_file(),
        "per-session MCP config must be written"
    );

    let updates = Arc::new(Mutex::new(Vec::<Value>::new()));
    let updates_cl = updates.clone();
    let outcome = driver
        .prompt(
            &opened.session_id,
            vec![PromptBlock::Text {
                text: "Say hello.".into(),
            }],
            5_000,
            Box::new(move |u| updates_cl.lock().expect("updates").push(u)),
        )
        .await
        .expect("first prompt");
    assert_eq!(outcome.response, "Hello world");
    assert_eq!(outcome.stop_reason.as_deref(), Some("end_turn"));
    let usage = outcome.usage.expect("usage");
    assert_eq!(usage.input_tokens, 12);
    assert_eq!(usage.cached_read_tokens, 3);
    assert_eq!(usage.output_tokens, 5);
    assert_eq!(usage.thought_tokens, 2);
    let captured = updates.lock().expect("updates").clone();
    assert!(captured.iter().any(|u| {
        u["sessionUpdate"] == "agent_thought_chunk" && u["content"]["text"] == "Checking workspace."
    }));
    assert!(captured.iter().any(|u| {
        u["sessionUpdate"] == "agent_message_chunk" && u["content"]["text"] == "Hello "
    }));

    let outcome2 = driver
        .prompt(
            &opened.session_id,
            vec![PromptBlock::Text {
                text: "Again.".into(),
            }],
            5_000,
            Box::new(|_| {}),
        )
        .await
        .expect("second prompt");
    assert_eq!(outcome2.response, "Hello world");

    let raw = fs::read_to_string(&log_path).expect("read claude call log");
    let calls: Vec<Value> = raw
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).expect("claude call json"))
        .collect();
    assert_eq!(calls.len(), 2);
    let argv0: Vec<&str> = calls[0]["argv"]
        .as_array()
        .expect("argv")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    let argv1: Vec<&str> = calls[1]["argv"]
        .as_array()
        .expect("argv")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(argv0.contains(&"--session-id"));
    assert!(argv0.contains(&opened.session_id.as_str()));
    assert!(!argv0.contains(&"--resume"));
    assert!(argv1.contains(&"--resume"));
    assert!(argv1.contains(&opened.session_id.as_str()));
    assert!(!argv1.contains(&"--session-id"));
    for argv in [&argv0, &argv1] {
        let tools_idx = argv
            .iter()
            .position(|arg| *arg == "--tools")
            .expect("--tools flag");
        assert_eq!(argv[tools_idx + 1], "");
        assert!(argv.contains(&"--strict-mcp-config"));
        assert!(argv.contains(&"--mcp-config"));
        assert!(argv.contains(&"--model"));
    }

    driver.close_session(&opened.session_id, 2_000).await;
    assert!(
        !mcp_config_path.exists(),
        "close_session must remove per-session MCP config"
    );
    driver.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn driver_contract_claude_code_cancelled_first_turn_resumes_next_prompt() {
    use std::collections::HashMap;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::process::Command;
    use std::time::Duration;

    use molten_core::history::PromptBlock;
    use molten_drivers::ReasoningDriver;
    use molten_drivers::SessionOpenOptions;
    use molten_drivers::claude_code::ClaudeCodeHarnessDriver;
    use tempfile::tempdir;

    if !Command::new("python3")
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success())
    {
        return;
    }

    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().to_path_buf();
    let cwd = state_dir.join("workspace");
    fs::create_dir_all(&cwd).expect("mkdir workspace");
    let log_path = state_dir.join("claude_cancel_calls.jsonl");
    let ready_path = state_dir.join("first_started");
    let script_path = state_dir.join("fake_claude_cancel.py");
    let script = r#"#!/usr/bin/env python3
import json, os, sys, time

log_path = os.environ["FAKE_CLAUDE_LOG"]
ready_path = os.environ["FAKE_CLAUDE_READY"]
argv = sys.argv[1:]
prompt = sys.stdin.read()
with open(log_path, "a", encoding="utf-8") as f:
    f.write(json.dumps({"argv": argv, "prompt": prompt}) + "\n")

if "--session-id" in argv:
    with open(ready_path, "w", encoding="utf-8") as f:
        f.write("started\n")
    time.sleep(30)
    sys.exit(0)

if "--resume" not in argv:
    sys.stderr.write("expected --resume after cancelled first turn\n")
    sys.exit(2)

sys.stdout.write(json.dumps({"type": "result", "result": "resumed ok"}) + "\n")
sys.stdout.flush()
"#;
    fs::write(&script_path, script).expect("write fake cancel script");
    let mut perms = fs::metadata(&script_path).expect("meta").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&script_path, perms).expect("chmod fake cancel script");

    let cfg = MoltenConfig {
        upstream: "claude-code".into(),
        claude: molten_core::config::ClaudeDriverConfig {
            bin: script_path.to_string_lossy().to_string(),
            disable_native_tools: true,
            strict_mcp: false,
            models: vec!["claude-sonnet-4-6".into()],
            ..Default::default()
        },
        ..Default::default()
    };
    let extra_env = HashMap::from([
        (
            "FAKE_CLAUDE_LOG".to_string(),
            log_path.to_string_lossy().to_string(),
        ),
        (
            "FAKE_CLAUDE_READY".to_string(),
            ready_path.to_string_lossy().to_string(),
        ),
    ]);
    let driver = ClaudeCodeHarnessDriver::new(&cfg, &cfg.claude, state_dir, cwd, extra_env);
    let opened = driver
        .new_session(SessionOpenOptions::default())
        .await
        .expect("new_session");

    let driver_cl = driver.clone();
    let sid = opened.session_id.clone();
    let first = tokio::spawn(async move {
        driver_cl
            .prompt(
                &sid,
                vec![PromptBlock::Text {
                    text: "first interrupted turn".into(),
                }],
                10_000,
                Box::new(|_| {}),
            )
            .await
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !ready_path.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "first child did not start"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    driver.cancel(&opened.session_id);
    let outcome1 = tokio::time::timeout(Duration::from_secs(5), first)
        .await
        .expect("first prompt join timeout")
        .expect("first prompt join")
        .expect("cancelled prompt returns Ok");
    assert_eq!(outcome1.stop_reason.as_deref(), Some("cancelled"));

    let outcome2 = driver
        .prompt(
            &opened.session_id,
            vec![PromptBlock::Text {
                text: "follow-up after interrupt".into(),
            }],
            5_000,
            Box::new(|_| {}),
        )
        .await
        .expect("second prompt after cancel must succeed with --resume");
    assert_eq!(outcome2.response, "resumed ok");

    let raw = fs::read_to_string(&log_path).expect("read cancel call log");
    let calls: Vec<Value> = raw
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).expect("call json"))
        .collect();
    assert_eq!(calls.len(), 2);
    let argv0: Vec<&str> = calls[0]["argv"]
        .as_array()
        .expect("argv0")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    let argv1: Vec<&str> = calls[1]["argv"]
        .as_array()
        .expect("argv1")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(argv0.contains(&"--session-id"));
    assert!(!argv0.contains(&"--resume"));
    assert!(argv1.contains(&"--resume"));
    assert!(!argv1.contains(&"--session-id"));

    driver.shutdown().await;
}

#[tokio::test]
async fn driver_contract_gemini_api() {
    let captured: Arc<Mutex<Vec<(String, String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
    let capture = captured.clone();
    let app = Router::new().fallback(move |req: Request| {
        let capture = capture.clone();
        async move {
            let method = req.method().to_string();
            let path = req.uri().path().to_string();
            let query = req.uri().query().unwrap_or("").to_string();
            let key = req
                .headers()
                .get("x-goog-api-key")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_string();
            let body_bytes = to_bytes(req.into_body(), 10 * 1024 * 1024)
                .await
                .unwrap_or_default();
            let body_val: Value = serde_json::from_slice(&body_bytes).unwrap_or(Value::Null);
            capture.lock().expect("capture").push((
                format!("{method} {path}?{query}"),
                key,
                body_val,
            ));
            if method == "GET" && path == "/v1beta/models" {
                return (
                    StatusCode::OK,
                    axum::Json(json!({
                        "models": [
                            {"name": "models/gemini-2.5-pro", "supportedGenerationMethods": ["generateContent", "countTokens"]},
                            {"name": "models/text-embedding-004", "supportedGenerationMethods": ["embedContent"]}
                        ]
                    })),
                )
                    .into_response();
            }
            if method == "POST" && path == "/v1beta/models/gemini-2.5-pro:generateContent" {
                return (
                    StatusCode::OK,
                    axum::Json(json!({
                        "candidates": [{"content": {"parts": [{"text": "Hello from Gemini"}]}, "finishReason": "STOP"}],
                        "usageMetadata": {"promptTokenCount": 11, "candidatesTokenCount": 7, "totalTokenCount": 18}
                    })),
                )
                    .into_response();
            }
            if method == "POST" && path == "/v1beta/models/gemini-2.5-pro:streamGenerateContent" {
                let sse = concat!(
                    "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Hel\"}]}}]}\n\n",
                    "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"lo\"},{\"functionCall\":{\"name\":\"Read\",\"args\":{\"file_path\":\"/a.rs\"}}}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":12,\"candidatesTokenCount\":2,\"totalTokenCount\":14}}\n\n"
                );
                return Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "text/event-stream")
                    .body(Body::from(sse))
                    .expect("sse response");
            }
            if method == "POST" && path == "/v1beta/models/rate-limited:generateContent" {
                return (
                    StatusCode::TOO_MANY_REQUESTS,
                    axum::Json(json!({
                        "error": {
                            "message": "quota exceeded",
                            "details": [{"retryDelay": "1.5s"}]
                        }
                    })),
                )
                    .into_response();
            }
            (StatusCode::NOT_FOUND, axum::Json(json!({"error": {"message": "not found"}})))
                .into_response()
        }
    });

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock gemini api");
    let addr = listener.local_addr().expect("mock addr");
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let client = GeminiApiClient::new(format!("http://{addr}/v1beta"), "test-key".into(), 5_000);
    let models = client.list_models().await.expect("list_models");
    assert_eq!(models, vec!["gemini-2.5-pro".to_string()]);

    let generated = client
        .generate(
            "gemini-2.5-pro",
            &json!({"contents": [{"role": "user", "parts": [{"text": "hi"}]}]}),
        )
        .await
        .expect("generate");
    assert_eq!(
        generated["candidates"][0]["content"]["parts"][0]["text"],
        "Hello from Gemini"
    );

    let mut streamed = String::new();
    let mut tool_calls = Vec::new();
    let mut last_usage: Option<Value> = None;
    client
        .stream_chunks("gemini-2.5-pro", &json!({"contents": []}), |chunk| {
            let (text, calls, usage) = extract_gemini_chunk(&chunk);
            streamed.push_str(&text);
            tool_calls.extend(calls);
            if usage.is_some() {
                last_usage = usage;
            }
        })
        .await
        .expect("stream_chunks");
    assert_eq!(streamed, "Hello");
    assert_eq!(tool_calls.len(), 1);
    assert_eq!(tool_calls[0]["function"]["name"], "Read");
    assert_eq!(
        last_usage.expect("usage")["prompt_tokens"].as_u64(),
        Some(12)
    );

    let err = client
        .generate("rate-limited", &json!({"contents": []}))
        .await
        .expect_err("rate-limited must fail");
    match err {
        DriverError::UpstreamHttp {
            status,
            message,
            retry_after_ms,
        } => {
            assert_eq!(status, 429);
            assert_eq!(retry_after_ms, Some(1500));
            assert!(message.contains("quota exceeded"), "message={message}");
        }
        other => panic!("unexpected driver error: {other:?}"),
    }

    let captured = captured.lock().expect("capture").clone();
    let models_req = captured
        .iter()
        .find(|(req, _, _)| req.starts_with("GET /v1beta/models?"))
        .expect("models request captured");
    assert_eq!(models_req.1, "test-key");
    let generate_req = captured
        .iter()
        .find(|(req, _, _)| req.starts_with("POST /v1beta/models/gemini-2.5-pro:generateContent"))
        .expect("generate request captured");
    assert_eq!(generate_req.1, "test-key");
    assert_eq!(generate_req.2["contents"][0]["parts"][0]["text"], "hi");
    let stream_req = captured
        .iter()
        .find(|(req, _, _)| {
            req.starts_with("POST /v1beta/models/gemini-2.5-pro:streamGenerateContent")
        })
        .expect("stream request captured");
    assert!(
        stream_req.0.contains("alt=sse"),
        "stream req={}",
        stream_req.0
    );

    let http = client.http_client();
    let cfg = MoltenConfig::default();
    let body = json!({
        "model": "gemini-2.5-pro",
        "reasoning_effort": "high",
        "messages": [
            {"role": "system", "content": "Be precise."},
            {"role": "user", "content": "Inspect /workspace/a.rs"}
        ],
        "tools": [{
            "type": "function",
            "function": {
                "name": "Read",
                "description": "read file",
                "parameters": {
                    "type": "object",
                    "$schema": "http://json-schema.org/draft-07/schema#",
                    "additionalProperties": false,
                    "properties": {"file_path": {"type": "string"}},
                    "required": ["file_path"]
                }
            }
        }]
    });
    let (converted, stats) = convert_openai_to_gemini(http, &body, &cfg).await;
    assert!(stats.entries >= 1);
    assert_eq!(
        converted["systemInstruction"]["parts"][0]["text"],
        "Be precise."
    );
    assert_eq!(
        converted["tools"][0]["functionDeclarations"][0]["name"],
        "Read"
    );
    let params = &converted["tools"][0]["functionDeclarations"][0]["parameters"];
    assert!(params.get("$schema").is_none());
    assert!(params.get("additionalProperties").is_none());
    assert_eq!(params["properties"]["file_path"]["type"], "string");
    assert_eq!(
        converted["generationConfig"]["thinkingConfig"]["thinkingBudget"],
        24576
    );

    let mut no_tools_body = body.clone();
    no_tools_body["tool_choice"] = json!("none");
    let (converted_none, _) = convert_openai_to_gemini(http, &no_tools_body, &cfg).await;
    assert!(converted_none.get("tools").is_none());

    server.abort();
}

#[cfg(unix)]
#[tokio::test]
async fn driver_contract_codex() {
    use std::collections::HashMap;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::process::Command;

    use molten_core::config::{CodexDriverConfig, UpstreamKind};
    use molten_core::history::PromptBlock;
    use molten_drivers::ReasoningDriver;
    use molten_drivers::SessionOpenOptions;
    use molten_drivers::codex::CodexHarnessDriver;
    use tempfile::tempdir;

    if !Command::new("python3")
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success())
    {
        return;
    }

    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");
    let cwd = state_dir.join("workspace");
    let codex_home = tmp.path().join("codex-home");
    fs::create_dir_all(&cwd).expect("mkdir workspace");
    fs::create_dir_all(&codex_home).expect("mkdir codex home");
    fs::write(
        codex_home.join("config.toml"),
        "model_verbosity = \"high\"\n\
         [mcp_servers.user_mcp]\n\
         command = \"/usr/bin/true\"\n\
         [mcp_servers.local_mcp]\n\
         url = \"http://127.0.0.1:9/mcp\"\n",
    )
    .expect("write user codex config fixture");
    let log_path = state_dir.join("codex_calls.jsonl");
    let script_path = state_dir.join("fake_codex.py");
    fs::create_dir_all(&state_dir).expect("mkdir state dir");

    let script = r#"#!/usr/bin/env python3
import hashlib, json, os, re, sys, time

log_path = os.environ["FAKE_CODEX_LOG"]
argv = sys.argv[1:]
if argv and argv[0] == "app-server":
    mode = os.environ.get("FAKE_CODEX_QUOTA_MODE", "ok")
    methods = []
    while True:
        raw = sys.stdin.readline()
        if not raw:
            break
        line = raw.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except Exception:
            continue
        methods.append(msg.get("method"))
        rid = msg.get("id")
        method = msg.get("method")
        if method == "initialize":
            if mode == "noisy_stderr":
                for i in range(400):
                    sys.stderr.write("stderr flood line %04d padding padding padding\n" % i)
                sys.stderr.flush()
            sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": rid, "result": {"userAgent": "fake-codex"}}) + "\n")
            sys.stdout.flush()
        elif method == "account/rateLimits/read":
            with open(log_path, "a", encoding="utf-8") as f:
                f.write(json.dumps({"argv": argv, "app_server": True, "methods": methods, "codex_home": os.environ.get("CODEX_HOME")}) + "\n")
            if mode == "rpc_error":
                sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": rid, "error": {"code": -32000, "message": "rateLimits unavailable"}}) + "\n")
            elif mode == "eof":
                sys.stderr.write("fatal: app-server crashed during quota read\n")
                sys.stderr.flush()
                sys.exit(3)
            else:
                sys.stdout.write(json.dumps({"jsonrpc": "2.0", "method": "account/rateLimits/updated", "params": {}}) + "\n")
                sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": rid, "result": {
                    "ordinaryUsageAllowed": True,
                    "rateLimits": {
                        "limitId": "codex",
                        "planType": "plus",
                        "primary": {"usedPercent": 6, "windowDurationMins": 300, "resetsAt": 1798303736},
                        "secondary": {"usedPercent": 1, "windowDurationMins": 10080, "resetsAt": 1798890536},
                    },
                    "rateLimitsByLimitId": {"codex": {
                        "limitId": "codex",
                        "planType": "plus",
                        "primary": {"usedPercent": 6, "windowDurationMins": 300, "resetsAt": 1798303736},
                        "secondary": {"usedPercent": 1, "windowDurationMins": 10080, "resetsAt": 1798890536},
                    }},
                }}) + "\n")
            sys.stdout.flush()
    sys.exit(0)

prompt = sys.stdin.read()
expect_lockdown = os.environ.get("FAKE_CODEX_EXPECT_LOCKDOWN", "1") == "1"
expect_strict_mcp = os.environ.get("FAKE_CODEX_EXPECT_STRICT_MCP", "1") == "1"
with open(log_path, "a", encoding="utf-8") as f:
    f.write(json.dumps({"argv": argv, "prompt": prompt, "codex_home": os.environ.get("CODEX_HOME")}) + "\n")

def fail(msg):
    sys.stderr.write(msg + "\n")
    sys.exit(2)

if not argv or argv[0] != "exec":
    fail("expected exec subcommand as first arg")
for flag in ["--skip-git-repo-check", "--json"]:
    if flag not in argv:
        fail("missing flag " + flag)
for forbidden_flag in ["--ignore-user-config", "--strict-config", "--dangerously-bypass-hook-trust"]:
    if forbidden_flag in argv:
        fail("config-isolating flag must not be used: " + forbidden_flag)
if argv[-2:] != ["--", "-"]:
    fail("expected trailing -- - prompt sentinel")
if prompt == "":
    fail("empty stdin prompt")

c_vals = [argv[i + 1] for i, a in enumerate(argv[:-1]) if a == "-c"]
has_resume = "resume" in argv
if has_resume:
    r_idx = argv.index("resume")
    dd_idx = argv.index("--")
    if r_idx > dd_idx:
        fail("resume after --")
    if "--all" not in argv[r_idx:dd_idx]:
        fail("resume missing --all before --")
    for i, a in enumerate(argv):
        if a in ("-c", "-m", "--strict-config") and i > r_idx:
            fail("global override placed after resume: " + a)

disable_maps = [v for v in c_vals if v.startswith("mcp_servers={")]
if expect_strict_mcp:
    expected_dis = 'mcp_servers={ "local_mcp" = { enabled = false }, "user_mcp" = { enabled = false } }'
    if expected_dis not in c_vals:
        fail("missing user mcp disable table in " + repr(c_vals))
    dis_idx = argv.index(expected_dis)
    harness_cmd_idx = next((i for i, a in enumerate(argv) if a.startswith("mcp_servers.harness.command=")), len(argv))
    if dis_idx > harness_cmd_idx:
        fail("disable table must precede mcp server injection")
else:
    if disable_maps:
        fail("user mcp disable table present while strict_mcp=false")

if expect_lockdown:
    required = [
        'approval_policy="never"', 'sandbox_mode="read-only"', 'web_search="disabled"',
        'features.shell_tool=false', 'features.unified_exec=false', 'features.view_image=false',
        'features.code_mode=false', 'features.multi_agent=false', 'features.multi_agent_v2=false',
        'features.goals=false', 'features.default_mode_request_user_input=false',
        'features.apply_patch_freeform=false', 'tools.update_plan.enabled=false',
        'tools.experimental_request_user_input.enabled=false',
        'agents.enabled=false', 'features.apps=false', 'features.plugins=false',
        'features.remote_plugin=false', 'features.computer_use=false', 'features.browser_use=false',
        'features.browser_use_external=false', 'features.in_app_browser=false',
        'features.image_generation=false', 'features.sleep_tool=false', 'features.tool_suggest=false',
        'features.memory_tool=false', 'features.web_search=false',
        'features.standalone_web_search=false', 'features.request_permissions_tool=false',
    ]
    for req in required:
        if req not in c_vals:
            fail("missing lockdown override " + req)
    if any(kv.startswith("features.code_mode_host=") for kv in c_vals):
        fail("features.code_mode_host must not be disabled or overridden")
    pre_hooks = [v for v in c_vals if v.startswith("hooks.PreToolUse=")]
    state_hooks = [v for v in c_vals if v.startswith("hooks.state=")]
    if len(pre_hooks) != 1 or len(state_hooks) != 1:
        fail("expected exactly one PreToolUse hook and one hooks.state override")
    if 'onFailure="block"' not in pre_hooks[0] or "timeout=10" not in pre_hooks[0]:
        fail("hook must fail closed with timeout=10 and onFailure=block")
    m = re.search(r'command="((?:[^"\\]|\\.)*)"', pre_hooks[0])
    if not m:
        fail("cannot extract hook command")
    hook_cmd = json.loads('"' + m.group(1) + '"')
    if " hook-gate --dialect codex" not in hook_cmd:
        fail("hook command must invoke molten hook-gate codex dialect")
    if expect_strict_mcp:
        if "--allow-all-mcp" in hook_cmd or "--allow-mcp-server 'local_mcp'" in hook_cmd:
            fail("strict_mcp hook command allowlist mismatch: " + hook_cmd)
        if any(v.startswith("mcp_servers.local_mcp_molten.command=") for v in c_vals):
            if "--allow-mcp-server 'local_mcp_molten'" not in hook_cmd:
                fail("hook allowlist missing aliased loopback server: " + hook_cmd)
    else:
        if "--allow-all-mcp" not in hook_cmd or "--allow-mcp-server" in hook_cmd:
            fail("non-strict hook command must pass --allow-all-mcp: " + hook_cmd)
    identity = {
        "event_name": "pre_tool_use",
        "hooks": [{"async": False, "command": hook_cmd, "onFailure": "block", "timeout": 10, "type": "command"}],
        "matcher": "*",
    }
    canonical = json.dumps(identity, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    expected_hash = "sha256:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    if ('trusted_hash = "' + expected_hash + '"') not in state_hooks[0]:
        fail("hook trusted_hash mismatch in " + state_hooks[0])
    if "/<session-flags>/config.toml:pre_tool_use:0:0" not in state_hooks[0] or "enabled = true" not in state_hooks[0]:
        fail("hooks.state missing session-flags trust key or enabled=true")
else:
    for kv in c_vals:
        if kv.startswith("features.shell_tool=") or kv.startswith("sandbox_mode="):
            fail("lockdown override present while disable_native_tools=false")
        if kv.startswith("hooks.PreToolUse=") or kv.startswith("hooks.state="):
            fail("gate hook present while disable_native_tools=false")

mcp_cmds = [v for v in c_vals if v.startswith("mcp_servers.harness.command=")]
if mcp_cmds:
    if 'mcp_servers.harness.default_tools_approval_mode="approve"' not in c_vals:
        fail("missing MCP auto approval")
    if "mcp_servers.harness.tool_timeout_sec=3600" not in c_vals:
        fail("missing MCP tool_timeout_sec")
    if 'mcp_servers.harness.omit_tools_from=["deferred"]' not in c_vals:
        fail("missing MCP omit_tools_from deferred")
    args_entries = [v.split("=", 1)[1] for v in c_vals if v.startswith("mcp_servers.harness.args=")]
    mcp_args = json.loads(args_entries[0])
    if "--session-id" not in mcp_args:
        fail("mcp args missing --session-id")
    if mcp_args.index("--session-id") + 1 >= len(mcp_args):
        fail("--session-id missing value")
    if not any(v.startswith('mcp_servers."foo.bar".command=') for v in c_vals):
        fail("dotted server key not quoted")
    if not any(v.startswith("mcp_servers.local_mcp_molten.command=") for v in c_vals):
        fail("conflicting local_mcp server must be injected under fresh alias local_mcp_molten")
    if any(v.startswith("mcp_servers.local_mcp.command=") for v in c_vals):
        fail("conflicting local_mcp base name must not be overridden in place")

def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

if "TRIGGER_RATE_LIMIT" in prompt:
    sys.stderr.write("ERROR: unexpected status 429 Too Many Requests: rate limit exceeded\n")
    sys.exit(1)
if "TRIGGER_MISSING_THREAD" in prompt:
    sys.stderr.write("Error: thread/resume: thread/resume failed: no rollout found for thread id 11111111-2222-3333-4444-555555555555 (code -32600)\n")
    sys.exit(1)
if "TRIGGER_SLOW" in prompt:
    time.sleep(5)

tid = "11111111-2222-3333-4444-555555555555"
if "resume" in argv:
    tid = argv[argv.index("resume") + 1]
emit({"type": "thread.started", "thread_id": tid})
emit({"type": "turn.started"})
emit({"type": "item.completed", "item": {"id": "i0", "type": "reasoning", "text": "thinking step"}})
emit({"type": "item.completed", "item": {"id": "w1", "type": "error", "message": "Model metadata fallback warning"}})
emit({"type": "error", "message": "Reconnecting... 1/5 (transient)"})
emit({"type": "item.completed", "item": {"id": "i1", "type": "agent_message", "text": "Hello from codex"}})
emit({"type": "turn.completed", "usage": {"input_tokens": 1200, "cached_input_tokens": 200, "cache_write_input_tokens": 0, "output_tokens": 30, "reasoning_output_tokens": 12}})
"#;
    fs::write(&script_path, script).expect("write fake codex script");
    let mut perms = fs::metadata(&script_path).expect("meta").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&script_path, perms).expect("chmod fake codex script");

    let cfg = MoltenConfig {
        upstream: "codex".into(),
        codex: CodexDriverConfig {
            bin: script_path.to_string_lossy().to_string(),
            codex_home: Some(codex_home.to_string_lossy().to_string()),
            effort: "medium".into(),
            disable_native_tools: true,
            strict_mcp: true,
            models: vec!["gpt-6.3-astra".into(), "gpt-6.2-astra".into()],
            ..Default::default()
        },
        ..Default::default()
    };
    let extra_env = HashMap::from([(
        "FAKE_CODEX_LOG".to_string(),
        log_path.to_string_lossy().to_string(),
    )]);
    let driver = CodexHarnessDriver::new(
        &cfg,
        &cfg.codex,
        state_dir.clone(),
        cwd.clone(),
        extra_env.clone(),
    );
    assert_eq!(driver.kind(), UpstreamKind::Codex);
    assert_eq!(driver.display_name(), "codex");
    assert_eq!(UpstreamKind::parse("codex"), UpstreamKind::Codex);
    assert_eq!(UpstreamKind::parse("codex-cli"), UpstreamKind::Codex);
    assert!(UpstreamKind::Codex.is_stateful_harness());
    assert!(driver.capabilities().safe_shutdown);
    let models = driver.list_models().await.expect("list_models");
    assert_eq!(models.len(), 2);
    assert_eq!(models[0].id, "gpt-6.3-astra");

    let mcp_servers = vec![
        json!({
            "name": "harness",
            "command": "/usr/local/bin/molten-test",
            "args": ["mcp-stdio", "http://127.0.0.1:1/internal/mcp", "tok", "/tmp/m.log"],
            "env": [{"name": "MOLTEN_TEST_ENV", "value": "1"}]
        }),
        json!({
            "name": "foo.bar",
            "command": "/usr/local/bin/molten-test",
            "args": ["mcp-stdio"]
        }),
        json!({
            "name": "local_mcp",
            "command": "/usr/local/bin/molten-test",
            "args": ["mcp-stdio"]
        }),
    ];
    let opened = driver
        .new_session(SessionOpenOptions {
            mcp_servers: mcp_servers.clone(),
            timeout_ms: 5_000,
            ..Default::default()
        })
        .await
        .expect("new_session");
    assert!(!opened.session_id.is_empty());

    let updates = Arc::new(Mutex::new(Vec::<Value>::new()));
    let updates_cl = updates.clone();
    let outcome = driver
        .prompt(
            &opened.session_id,
            vec![PromptBlock::Text {
                text: "Say hello.".into(),
            }],
            10_000,
            Box::new(move |u| updates_cl.lock().expect("updates").push(u)),
        )
        .await
        .expect("first prompt");
    assert_eq!(outcome.response, "Hello from codex");
    assert_eq!(outcome.stop_reason.as_deref(), Some("end_turn"));
    let usage = outcome.usage.expect("usage");
    assert_eq!(usage.input_tokens, 1000);
    assert_eq!(usage.cached_read_tokens, 200);
    assert_eq!(usage.output_tokens, 30);
    assert_eq!(usage.thought_tokens, 12);
    assert_eq!(usage.total_tokens, Some(1230));

    let captured = updates.lock().expect("updates").clone();
    assert!(captured.iter().any(|u| {
        u["sessionUpdate"] == "agent_thought_chunk" && u["content"]["text"] == "thinking step"
    }));
    assert!(captured.iter().any(|u| {
        u["sessionUpdate"] == "agent_message_chunk" && u["content"]["text"] == "Hello from codex"
    }));
    assert!(!captured.iter().any(|u| {
        u["content"]["text"]
            .as_str()
            .is_some_and(|t| t.contains("Model metadata fallback warning"))
    }));

    let read_calls = || -> Vec<Value> {
        fs::read_to_string(&log_path)
            .expect("read codex call log")
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).expect("call json"))
            .collect()
    };
    let c0 = read_calls();
    assert_eq!(c0.len(), 1);
    assert_eq!(c0[0]["prompt"], json!("Say hello."));
    assert_eq!(
        c0[0]["codex_home"].as_str(),
        Some(codex_home.to_string_lossy().as_ref())
    );
    let argv0: Vec<String> = c0[0]["argv"]
        .as_array()
        .expect("argv")
        .iter()
        .filter_map(Value::as_str)
        .map(ToOwned::to_owned)
        .collect();
    assert!(!argv0.iter().any(|a| a == "resume"));
    let harness_args_raw = argv0
        .iter()
        .find_map(|a| a.strip_prefix("mcp_servers.harness.args="))
        .expect("mcp_servers.harness.args override");
    let harness_args: Vec<String> =
        serde_json::from_str(harness_args_raw).expect("mcp args json array");
    let sid_pos = harness_args
        .iter()
        .position(|a| a == "--session-id")
        .expect("mcp --session-id");
    assert_eq!(harness_args[sid_pos + 1], opened.session_id);
    assert!(
        argv0
            .iter()
            .any(|a| a.starts_with("mcp_servers.\"foo.bar\".command="))
    );

    driver
        .set_model(&opened.session_id, "gpt-6.2-astra-high")
        .await
        .expect("set_model");
    let outcome2 = driver
        .prompt(
            &opened.session_id,
            vec![PromptBlock::Text {
                text: "Second turn.".into(),
            }],
            10_000,
            Box::new(|_| {}),
        )
        .await
        .expect("second prompt");
    assert_eq!(outcome2.response, "Hello from codex");
    let c1 = read_calls();
    assert_eq!(c1.len(), 2);
    let argv1: Vec<String> = c1[1]["argv"]
        .as_array()
        .expect("argv")
        .iter()
        .filter_map(Value::as_str)
        .map(ToOwned::to_owned)
        .collect();
    let r_pos = argv1
        .iter()
        .position(|a| a == "resume")
        .expect("resume arg");
    assert_eq!(argv1[r_pos + 1], "11111111-2222-3333-4444-555555555555");
    let m_pos = argv1.iter().position(|a| a == "-m").expect("-m flag");
    assert_eq!(argv1[m_pos + 1], "gpt-6.2-astra");
    assert!(argv1.contains(&"model_reasoning_effort=\"high\"".to_string()));

    let reopened = driver
        .load_session(
            &opened.session_id,
            SessionOpenOptions {
                mcp_servers: mcp_servers.clone(),
                ..Default::default()
            },
        )
        .await
        .expect("load_session");
    assert_eq!(reopened.session_id, opened.session_id);
    assert!(
        driver
            .load_session("missing-session-id", SessionOpenOptions::default())
            .await
            .is_err()
    );

    let restarted = CodexHarnessDriver::new(&cfg, &cfg.codex, state_dir.clone(), cwd.clone(), {
        let mut env = extra_env.clone();
        env.insert("FAKE_CODEX_EXPECT_LOCKDOWN".into(), "1".into());
        env
    });
    restarted
        .load_session(
            &opened.session_id,
            SessionOpenOptions {
                mcp_servers: mcp_servers.clone(),
                ..Default::default()
            },
        )
        .await
        .expect("load_session after restart");
    restarted
        .prompt(
            &opened.session_id,
            vec![PromptBlock::Text {
                text: "After restart.".into(),
            }],
            10_000,
            Box::new(|_| {}),
        )
        .await
        .expect("prompt after restart");
    let c2 = read_calls();
    let argv2: Vec<&str> = c2.last().expect("last call")["argv"]
        .as_array()
        .expect("argv")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    let r2 = argv2
        .iter()
        .position(|a| *a == "resume")
        .expect("resume after restart");
    assert_eq!(argv2[r2 + 1], "11111111-2222-3333-4444-555555555555");

    let rl_err = restarted
        .prompt(
            &opened.session_id,
            vec![PromptBlock::Text {
                text: "TRIGGER_RATE_LIMIT".into(),
            }],
            10_000,
            Box::new(|_| {}),
        )
        .await
        .expect_err("rate limit should fail");
    assert!(rl_err.is_rate_limit());
    assert!(rl_err.is_failover_eligible());

    let missing_err = restarted
        .prompt(
            &opened.session_id,
            vec![PromptBlock::Text {
                text: "TRIGGER_MISSING_THREAD".into(),
            }],
            10_000,
            Box::new(|_| {}),
        )
        .await
        .expect_err("missing rollout should fail");
    assert!(missing_err.is_session_rebuild_eligible());

    restarted
        .prompt(
            &opened.session_id,
            vec![PromptBlock::Text {
                text: "Retry after missing thread.".into(),
            }],
            10_000,
            Box::new(|_| {}),
        )
        .await
        .expect("retry after missing thread");
    let c3 = read_calls();
    let argv_last: Vec<&str> = c3.last().expect("last call")["argv"]
        .as_array()
        .expect("argv")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        !argv_last.contains(&"resume"),
        "missing thread must clear persisted mapping so next turn starts fresh"
    );

    let slow_sess = restarted
        .new_session(SessionOpenOptions {
            mcp_servers: mcp_servers.clone(),
            ..Default::default()
        })
        .await
        .expect("slow session");
    let timeout_err = restarted
        .prompt(
            &slow_sess.session_id,
            vec![PromptBlock::Text {
                text: "TRIGGER_SLOW".into(),
            }],
            300,
            Box::new(|_| {}),
        )
        .await
        .expect_err("slow turn must time out");
    assert!(matches!(timeout_err, DriverError::Timeout(_)));

    let cancel_sess = restarted
        .new_session(SessionOpenOptions {
            mcp_servers: mcp_servers.clone(),
            ..Default::default()
        })
        .await
        .expect("cancel session");
    let cancel_driver = restarted.clone();
    let cancel_sid = cancel_sess.session_id.clone();
    let cancel_handle = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        cancel_driver.cancel(&cancel_sid);
    });
    let cancelled = restarted
        .prompt(
            &cancel_sess.session_id,
            vec![PromptBlock::Text {
                text: "TRIGGER_SLOW".into(),
            }],
            10_000,
            Box::new(|_| {}),
        )
        .await
        .expect("cancelled prompt returns outcome");
    cancel_handle.await.expect("cancel task");
    assert_eq!(cancelled.stop_reason.as_deref(), Some("cancelled"));

    let unlocked_cfg = CodexDriverConfig {
        disable_native_tools: false,
        ..cfg.codex.clone()
    };
    let mut unlocked_env = extra_env.clone();
    unlocked_env.insert("FAKE_CODEX_EXPECT_LOCKDOWN".to_string(), "0".to_string());
    let unlocked = CodexHarnessDriver::new(
        &cfg,
        &unlocked_cfg,
        state_dir.clone(),
        cwd.clone(),
        unlocked_env,
    );
    let u_sess = unlocked
        .new_session(SessionOpenOptions::default())
        .await
        .expect("unlocked session");
    let u_out = unlocked
        .prompt(
            &u_sess.session_id,
            vec![PromptBlock::Text {
                text: "No lockdown check.".into(),
            }],
            10_000,
            Box::new(|_| {}),
        )
        .await
        .expect("unlocked prompt");
    assert_eq!(u_out.response, "Hello from codex");

    let open_mcp_cfg = CodexDriverConfig {
        strict_mcp: false,
        disable_native_tools: true,
        ..cfg.codex.clone()
    };
    let mut open_mcp_env = extra_env.clone();
    open_mcp_env.insert("FAKE_CODEX_EXPECT_STRICT_MCP".to_string(), "0".to_string());
    let open_mcp = CodexHarnessDriver::new(
        &cfg,
        &open_mcp_cfg,
        state_dir.clone(),
        cwd.clone(),
        open_mcp_env,
    );
    let om_sess = open_mcp
        .new_session(SessionOpenOptions {
            mcp_servers: mcp_servers.clone(),
            ..Default::default()
        })
        .await
        .expect("open mcp session");
    let om_out = open_mcp
        .prompt(
            &om_sess.session_id,
            vec![PromptBlock::Text {
                text: "Open user MCP, native gate on.".into(),
            }],
            10_000,
            Box::new(|_| {}),
        )
        .await
        .expect("open mcp prompt");
    assert_eq!(om_out.response, "Hello from codex");
    open_mcp.shutdown().await;

    let quota = driver.query_quota().await.expect("query_quota");
    assert_eq!(quota["rateLimits"]["primary"]["usedPercent"], 6);
    assert_eq!(
        quota["rateLimits"]["secondary"]["windowDurationMins"],
        10080
    );
    let calls = read_calls();
    let last = calls.last().expect("app-server call log");
    assert_eq!(last["app_server"], true);
    assert_eq!(
        last["methods"],
        json!(["initialize", "initialized", "account/rateLimits/read"])
    );
    assert_eq!(
        last["codex_home"],
        cfg.codex.codex_home.clone().unwrap_or_default()
    );

    let make_driver_with_mode = |mode: &str| {
        let mut cfg_mode = cfg.clone();
        cfg_mode
            .codex
            .env
            .insert("FAKE_CODEX_QUOTA_MODE".to_string(), mode.to_string());
        let mut env_mode = extra_env.clone();
        env_mode.insert("FAKE_CODEX_QUOTA_MODE".to_string(), mode.to_string());
        CodexHarnessDriver::new(
            &cfg_mode,
            &cfg_mode.codex,
            state_dir.clone(),
            cwd.clone(),
            env_mode,
        )
    };

    let noisy = make_driver_with_mode("noisy_stderr");
    let noisy_quota = noisy
        .query_quota()
        .await
        .expect("query_quota must not deadlock on noisy stderr");
    assert_eq!(noisy_quota["rateLimits"]["primary"]["usedPercent"], 6);
    noisy.shutdown().await;

    let rpc_err = make_driver_with_mode("rpc_error");
    let err = rpc_err
        .query_quota()
        .await
        .expect_err("rpc_error must fail");
    assert!(
        err.to_string().contains("rateLimits unavailable"),
        "err={err}"
    );
    rpc_err.shutdown().await;

    let eof_err = make_driver_with_mode("eof");
    let err = eof_err.query_quota().await.expect_err("eof must fail");
    assert!(
        err.to_string()
            .contains("app-server crashed during quota read"),
        "err={err}"
    );
    eof_err.shutdown().await;

    driver.clean_saved_session(&opened.session_id).await;
    assert!(
        driver
            .load_session(&opened.session_id, SessionOpenOptions::default())
            .await
            .is_err(),
        "clean_saved_session must forget persisted thread mapping"
    );
    restarted.shutdown().await;
    unlocked.shutdown().await;
}

#[test]
fn codex_hook_gate_dialect_cli_decisions() {
    use std::io::Write;
    use std::process::{Command, Stdio};

    fn run_gate(extra: &[&str], stdin_bytes: &[u8]) -> (bool, Value) {
        let mut child = Command::new(env!("CARGO_BIN_EXE_molten"))
            .arg("hook-gate")
            .arg("--dialect")
            .arg("codex")
            .args(extra)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn molten hook-gate");
        child
            .stdin
            .take()
            .expect("stdin")
            .write_all(stdin_bytes)
            .expect("write hook stdin");
        let out = child.wait_with_output().expect("wait hook-gate");
        let val: Value = serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
            panic!(
                "hook-gate stdout must be JSON ({e}): {:?}",
                String::from_utf8_lossy(&out.stdout)
            )
        });
        (out.status.success(), val)
    }

    let strict_args = [
        "--allow-mcp-server",
        "local_mcp",
        "--allow-mcp-server",
        "team.srv",
    ];
    for allowed_tool in ["mcp__local_mcp__ping", "mcp__team.srv__read"] {
        let (ok, val) = run_gate(
            &strict_args,
            json!({"tool_name": allowed_tool}).to_string().as_bytes(),
        );
        assert!(ok);
        assert_eq!(val, json!({}), "expected allow for {allowed_tool}");
    }

    for denied_tool in [
        "mcp__local_mcp__",
        "mcp__local_mcp_evil__ping",
        "mcp__other__ping",
        "apply_patch",
        "exec_command",
        "read_mcp_resource",
        "list_mcp_resources",
    ] {
        let (ok, val) = run_gate(
            &strict_args,
            json!({"tool_name": denied_tool}).to_string().as_bytes(),
        );
        assert!(ok, "deny must exit 0 for Codex protocol");
        assert_eq!(
            val.pointer("/hookSpecificOutput/permissionDecision")
                .and_then(Value::as_str),
            Some("deny"),
            "expected deny for {denied_tool}"
        );
        assert_eq!(
            val.pointer("/hookSpecificOutput/hookEventName")
                .and_then(Value::as_str),
            Some("PreToolUse")
        );
        assert!(
            val.pointer("/hookSpecificOutput/permissionDecisionReason")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty())
        );
        assert!(val.get("decision").is_none());
    }

    let (ok, val) = run_gate(
        &["--allow-all-mcp"],
        br#"{"tool_name":"mcp__user_mcp__run"}"#,
    );
    assert!(ok);
    assert_eq!(val, json!({}));
    let (ok, val) = run_gate(&["--allow-all-mcp"], br#"{"tool_name":"apply_patch"}"#);
    assert!(ok);
    assert_eq!(
        val.pointer("/hookSpecificOutput/permissionDecision")
            .and_then(Value::as_str),
        Some("deny")
    );

    let (ok, val) = run_gate(&strict_args, b"not-json");
    assert!(ok);
    assert_eq!(
        val.pointer("/hookSpecificOutput/permissionDecision")
            .and_then(Value::as_str),
        Some("deny"),
        "malformed stdin must fail closed"
    );

    let bad_dialect = Command::new(env!("CARGO_BIN_EXE_molten"))
        .args(["hook-gate", "--dialect", "bogus"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("run bogus dialect");
    assert!(!bad_dialect.success());
}
