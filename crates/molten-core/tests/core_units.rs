use std::collections::BTreeMap;

use molten_core::anchors::{
    SuspendedCallMeta, async_tool_args, classify_read_image_followup, ephemeral_kind,
};
use molten_core::config::{MoltenConfig, UpstreamKind};
use molten_core::context_store::ContextStore;
use molten_core::history::{
    MediaBudgets, PromptBlock, TurnBuildOptions, build_turn, chain_of, extract_context_blocks,
    extract_workspace_dir, fingerprints, legacy_chain_of, runtime_of,
};
use molten_core::hook_gate::{hook_decision, is_allowed_mcp_schema_read};
use molten_core::protocol::{
    DownstreamProtocol, ProtocolStreamEncoder, format_non_stream_reply,
    format_non_stream_tool_calls, normalize_inbound_request,
};
use molten_core::session::{BranchBook, BranchRecord, read_archive};
use molten_core::spill::{
    SPILL_INLINE_MAX_BYTES, SPILL_READ_INLINE_MAX_BYTES, format_tool_output, is_non_background_tool,
};
use molten_core::tasks::{TaskLedger, parse_task_notification};
use molten_core::trace::redact_trace_payload;
use molten_core::translate::{
    ModelEntry, UpstreamUsage, base_models, estimate_window_tokens, resolve_model, window_usage,
};
use serde_json::{Value, json};
use tempfile::tempdir;

#[test]
fn config_parses_both_toml_and_json_and_enforces_fail_closed_security() {
    let mut cfg = MoltenConfig::default();
    let warnings = cfg.validate().expect("loopback CHANGE_ME warns, not fails");
    assert!(!warnings.is_empty());

    cfg.key = "   ".to_string();
    assert!(
        cfg.validate().is_err(),
        "empty gateway key must fail closed"
    );

    cfg.key = "CHANGE_ME".to_string();
    cfg.host = "0.0.0.0".to_string();
    assert!(
        cfg.validate().is_err(),
        "non-loopback CHANGE_ME must fail closed"
    );

    cfg.key = "molten_production_secret_key_0123456789".to_string();
    assert!(cfg.validate().expect("valid non-loopback key").is_empty());

    let toml_cfg = MoltenConfig::parse_str(
        r#"
        host = "127.0.0.1"
        port = 8399
        key = "molten_unit_test_secret"
        upstream = "claude-code"
        [claude]
        effort = "medium"
        [dsh]
        enabled = true
        provider = "deepseek-official"
        default_model = "deepseek-flash"
        "#,
        Some("toml"),
    )
    .expect("valid toml");
    assert_eq!(toml_cfg.port, 8399);
    assert_eq!(toml_cfg.upstream_kind(), UpstreamKind::ClaudeCode);
    assert_eq!(toml_cfg.claude.effort, "medium");
    assert!(toml_cfg.dsh.enabled);
    assert!(toml_cfg.has_dsh_secondary());

    let json_cfg = MoltenConfig::parse_str(
        r#"{"host":"127.0.0.1","port":8400,"key":"molten_json_secret","driver":"apikey"}"#,
        Some("json"),
    )
    .expect("valid json");
    assert_eq!(json_cfg.port, 8400);
    assert_eq!(json_cfg.upstream_kind(), UpstreamKind::GeminiApi);
}

#[test]
fn hook_gate_enforces_strict_native_tool_lockdown() {
    assert!(is_allowed_mcp_schema_read(
        "/opt/home/.gemini/antigravity-cli/mcp/local_mcp/Read.json"
    ));
    assert!(!is_allowed_mcp_schema_read(
        "/opt/home/.gemini/antigravity-cli/mcp/local_mcp/../../secrets.txt"
    ));
    assert!(!is_allowed_mcp_schema_read(
        "antigravity-cli/mcp/local_mcp/Read.json"
    ));
    assert!(!is_allowed_mcp_schema_read(
        "/opt/home/.gemini/antigravity-cli/mcp/local_mcp/"
    ));
    assert!(!is_allowed_mcp_schema_read("/workspace/src/main.rs"));

    let allow_mcp = hook_decision(&json!({
        "toolCall": { "name": "call_mcp_tool", "args": { "ServerName": "local_mcp", "ToolName": "Read" } }
    }));
    assert_eq!(allow_mcp.decision, "allow");

    let allow_schema = hook_decision(&json!({
        "toolCall": {
            "name": "read_file",
            "args": { "Path": "/opt/runtime/antigravity-cli/mcp/local_mcp/Bash.json" }
        }
    }));
    assert_eq!(allow_schema.decision, "allow");

    for blocked in [
        "read_file",
        "run_command",
        "write_file",
        "invoke_subagent",
        "swarm",
    ] {
        let deny = hook_decision(&json!({
            "toolCall": { "name": blocked, "args": { "Path": "/workspace/Cargo.toml" } }
        }));
        assert_eq!(deny.decision, "deny", "must block native tool {blocked}");
        assert!(deny.reason.as_deref().unwrap_or("").contains("local_mcp"));
        assert!(deny.hook_specific_output.is_none());
    }

    let allow_dsh_mcp = hook_decision(&json!({
        "hook_event_name": "PreToolUse",
        "tool_name": "mcp__local_mcp__Read",
        "tool_input": { "file_path": "/workspace/Cargo.toml" }
    }));
    assert_eq!(allow_dsh_mcp.decision, "allow");
    assert_eq!(
        allow_dsh_mcp
            .hook_specific_output
            .as_ref()
            .unwrap()
            .permission_decision,
        "allow"
    );

    let deny_dsh_bash = hook_decision(&json!({
        "hook_event_name": "PreToolUse",
        "tool_name": "bash",
        "tool_input": { "command": "ls" }
    }));
    assert_eq!(deny_dsh_bash.decision, "deny");
    assert_eq!(
        deny_dsh_bash
            .hook_specific_output
            .as_ref()
            .unwrap()
            .permission_decision,
        "deny"
    );
}

#[test]
fn protocol_normalizes_and_encodes_all_three_downstream_dialects() {
    let anth = normalize_inbound_request(
        DownstreamProtocol::AnthropicMessages,
        json!({
            "model": "claude-sonnet-4-6",
            "system": "Follow strict workspace hygiene.",
            "stream": true,
            "messages": [
                { "role": "user", "content": [{ "type": "text", "text": "Inspect Cargo.toml" }] },
                {
                    "role": "assistant",
                    "content": [
                        { "type": "thinking", "thinking": "Checking manifest" },
                        { "type": "tool_use", "id": "toolu_1", "name": "Read", "input": { "file_path": "/repo/Cargo.toml" } }
                    ]
                },
                {
                    "role": "user",
                    "content": [
                        { "type": "tool_result", "tool_use_id": "toolu_1", "content": "[workspace]" }
                    ]
                }
            ]
        }),
    )
    .expect("normalize anthropic");
    let msgs = anth["messages"].as_array().expect("messages array");
    assert_eq!(msgs[0]["role"], "system");
    assert_eq!(msgs[1]["role"], "user");
    assert_eq!(msgs[2]["role"], "assistant");
    assert_eq!(msgs[3]["role"], "tool");
    assert_eq!(msgs[3]["tool_call_id"], "toolu_1");

    let resp = normalize_inbound_request(
        DownstreamProtocol::OpenAiResponses,
        json!({
            "model": "gemini-2.5-pro",
            "instructions": "Be concise.",
            "input": [
                { "type": "message", "role": "user", "content": "Run check" },
                { "type": "function_call", "call_id": "call_9", "name": "Bash", "arguments": "{\"command\":\"cargo check\"}" },
                { "type": "function_call_output", "call_id": "call_9", "output": "Finished" }
            ]
        }),
    )
    .expect("normalize responses");
    let rmsgs = resp["messages"].as_array().expect("responses messages");
    assert_eq!(rmsgs.len(), 4);
    assert_eq!(rmsgs[2]["tool_calls"][0]["id"], "call_9");
    assert_eq!(rmsgs[3]["role"], "tool");

    let usage = json!({ "prompt_tokens": 120, "completion_tokens": 30, "total_tokens": 150 });
    for proto in [
        DownstreamProtocol::OpenAiChat,
        DownstreamProtocol::OpenAiResponses,
        DownstreamProtocol::AnthropicMessages,
    ] {
        let reply = format_non_stream_reply(
            proto,
            "rid1",
            1_700_000_000,
            "m1",
            "done",
            Some("thought"),
            &usage,
        );
        assert!(reply.is_object());
        let tc = format_non_stream_tool_calls(
            proto,
            "rid2",
            1_700_000_000,
            "m1",
            &[json!({
                "index": 0,
                "id": "call_abc",
                "type": "function",
                "function": { "name": "Read", "arguments": "{\"file_path\":\"/repo/a.rs\"}" }
            })],
            Some("need file"),
            &usage,
        );
        assert!(tc.is_object());

        let mut enc = ProtocolStreamEncoder::new(proto, "rid3", 1_700_000_000, "m1");
        let s1 = enc.encode_text("hello ");
        let s2 = enc.encode_text("world");
        assert!(!s1.is_empty() && !s2.is_empty());
    }
}

#[test]
fn context_store_and_spill_tickets_bound_large_outputs() {
    let tmp = tempdir().expect("tempdir");
    let store = ContextStore::new(
        tmp.path(),
        Some(3_600_000),
        Some(50),
        Some(16 * 1024 * 1024),
    );

    let body = json!({
        "messages": [
            {
                "role": "user",
                "content": format!(
                    "<system-reminder>\nAs you answer the user's questions, you can use the following context:\n# Environment\ncwd=/repo\n</system-reminder>\n{}",
                    "history line\n".repeat(3500)
                )
            },
            { "role": "assistant", "content": "Acknowledged." },
            { "role": "user", "content": "Summarize changes." }
        ]
    });

    let rt = tokio::runtime::Runtime::new().expect("rt");
    let turn = rt.block_on(build_turn(
        &body,
        &TurnBuildOptions::default(),
        &MediaBudgets::default(),
    ));
    assert!(
        !turn.extracted_blocks.is_empty(),
        "oversized pre-request history must externalize into cb-* blocks"
    );
    let written = store
        .persist_context_blocks("sess-alpha", &turn.extracted_blocks, "rid01")
        .expect("persisted");
    assert!(written.0 >= 1);

    let first_id = &turn.extracted_blocks[0].block_id;
    let page = store.read_context_block_response(
        "sess-alpha",
        &json!({ "block_id": first_id, "offset": 0, "limit": 2048 }),
    );
    assert!(!page.is_error);
    let page_json: Value = serde_json::from_str(&page.text).expect("valid json page");
    assert_eq!(page_json["block_id"], first_id.as_str());

    let huge_output = (1..=600)
        .map(|i| format!("line {i}: compiler diagnostic detail payload for verification"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(huge_output.len() > SPILL_INLINE_MAX_BYTES);
    let spilled = format_tool_output(&huge_output, tmp.path(), "Bash", false);
    assert!(spilled.spilled);
    assert!(spilled.text.len() <= SPILL_INLINE_MAX_BYTES);
    let receipt: Value = serde_json::from_str(&spilled.text).expect("valid spill json receipt");
    assert_eq!(receipt["status"], "spilled");
    let spill_path = receipt["output_file"].as_str().expect("output_file");
    assert!(std::path::Path::new(spill_path).exists());

    let medium_source = "pub fn sample_line() -> usize { 42 }\n".repeat(600);
    assert!(medium_source.len() > SPILL_INLINE_MAX_BYTES);
    assert!(medium_source.len() <= SPILL_READ_INLINE_MAX_BYTES);
    let read_inline = format_tool_output(&medium_source, tmp.path(), "Read", false);
    assert!(!read_inline.spilled);
    assert_eq!(read_inline.text, medium_source);

    let oversized_source = "pub fn sample_line() -> usize { 42 }\n".repeat(1200);
    assert!(oversized_source.len() > SPILL_READ_INLINE_MAX_BYTES);
    let read_spilled = format_tool_output(&oversized_source, tmp.path(), "Read", false);
    assert!(read_spilled.spilled);
    assert!(read_spilled.text.len() <= SPILL_INLINE_MAX_BYTES);
    let read_receipt: Value =
        serde_json::from_str(&read_spilled.text).expect("valid read spill receipt");
    assert_eq!(read_receipt["status"], "spilled");
    assert!(
        read_receipt["hint"]
            .as_str()
            .unwrap_or("")
            .contains(&SPILL_READ_INLINE_MAX_BYTES.to_string())
    );
}

#[tokio::test]
async fn history_compaction_boundary_and_tool_choice_none_zero_phantom_cb() {
    let huge_prior = "A".repeat(40_000);
    let compaction_msg = format!(
        "This session is being continued from a previous conversation that ran out of context.\nThe summary below covers the earlier portion of the conversation.\n\nSummary:\n1. Built initial crate.\n\n{huge_prior}"
    );
    let body = json!({
        "messages": [
            { "role": "user", "content": compaction_msg },
            { "role": "assistant", "content": "Ready." },
            { "role": "user", "content": "Implement the final endpoint." }
        ]
    });

    let with_mcp = build_turn(
        &body,
        &TurnBuildOptions {
            context_block_available: true,
            ..Default::default()
        },
        &MediaBudgets::default(),
    )
    .await;
    let joined_with_mcp = with_mcp
        .blocks
        .iter()
        .filter_map(|b| match b {
            PromptBlock::Text { text } => Some(text.as_str()),
            PromptBlock::Image { .. } => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(joined_with_mcp.contains("=== Compaction boundary"));
    assert!(joined_with_mcp.contains("[context-block id=cb-"));
    assert!(joined_with_mcp.contains("Implement the final endpoint."));

    let without_mcp = build_turn(
        &body,
        &TurnBuildOptions {
            context_block_available: false,
            ..Default::default()
        },
        &MediaBudgets::default(),
    )
    .await;
    let joined_no_mcp = without_mcp
        .blocks
        .iter()
        .filter_map(|b| match b {
            PromptBlock::Text { text } => Some(text.as_str()),
            PromptBlock::Image { .. } => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        !joined_no_mcp.contains("cb-"),
        "tool_choice=none must emit zero phantom cb-* pointers: {joined_no_mcp}"
    );
    assert!(joined_no_mcp.contains("[omitted"));
}

#[test]
fn anchors_ephemeral_read_image_and_120s_tool_guardrails() {
    let empty_headers = BTreeMap::new();
    let title_req = json!({
        "messages": [
            { "role": "user", "content": "Create a concise title for an AI coding-assistant session." }
        ]
    });
    assert_eq!(
        ephemeral_kind(&title_req, &empty_headers),
        Some("session-title")
    );

    let normal_quoting = json!({
        "messages": [
            { "role": "user", "content": "In engine.rs, why do we filter prompts like `Create a concise title for an AI coding-assistant session` in ephemeral_kind?" }
        ]
    });
    assert_eq!(
        ephemeral_kind(&normal_quoting, &empty_headers),
        None,
        "quoting side-channel text inside normal engineering query must not trigger ephemeral"
    );

    let bash_tool = json!({
        "name": "Bash",
        "inputSchema": {
            "type": "object",
            "properties": {
                "command": { "type": "string" },
                "timeout": { "type": "number" },
                "run_in_background": { "type": "boolean" }
            }
        }
    });
    let clamped = async_tool_args(
        &bash_tool,
        &json!({ "command": "cargo test", "timeout": 600_000 }),
    );
    let clamped_timeout = clamped
        .get("timeout")
        .and_then(Value::as_u64)
        .unwrap_or(120_000);
    let auto_bg = clamped
        .get("run_in_background")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    assert!(
        auto_bg || clamped_timeout <= 120_000,
        "long shell command must either background or clamp <= 120s: {clamped}"
    );

    for ro in ["Read", "Edit", "Write", "Glob", "Grep"] {
        assert!(
            is_non_background_tool(ro),
            "{ro} must stay in foreground whitelist"
        );
    }

    let png_1x1 = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";
    let img_cls = classify_read_image_followup(
        &[SuspendedCallMeta {
            index: 0,
            name: "Read".to_string(),
            is_live: true,
        }],
        &[json!({
            "role": "user",
            "content": [
                { "type": "text", "text": "[Image from Read]" },
                { "type": "image_url", "image_url": { "url": png_1x1 } }
            ]
        })],
        4,
        8 * 1024 * 1024,
        12 * 1024 * 1024,
    );
    assert!(img_cls.is_read_image);
    assert_eq!(img_cls.target_call_index, Some(0));
    assert_eq!(img_cls.direct_blocks.len(), 1);
}

#[test]
fn dual_ledger_usage_session_book_tasks_and_trace_redaction() {
    let body = json!({
        "messages": [
            { "role": "system", "content": "System prompt tokens here." },
            { "role": "user", "content": "Calculate usage reconciliation." }
        ]
    });
    let win_tok = estimate_window_tokens(&body);
    assert!(win_tok > 0);

    let leg1 = window_usage(
        win_tok,
        None,
        None,
        Some("thinking step"),
        Some(&[json!({"id":"call_1","function":{"name":"Read","arguments":"{}"}})]),
    );
    assert!(leg1["prompt_tokens"].as_u64().unwrap() > 0);
    let est1_in = leg1["magpie_estimated"]["prompt_tokens"]
        .as_u64()
        .unwrap_or(0);
    let est1_out = leg1["magpie_estimated"]["completion_tokens"]
        .as_u64()
        .unwrap_or(0);
    assert_eq!(est1_in, win_tok);

    let real = UpstreamUsage {
        input_tokens: win_tok + 500,
        cached_read_tokens: 200,
        output_tokens: est1_out + 90,
        thought_tokens: 45,
        total_tokens: None,
    };
    let leg2 = window_usage(win_tok + 100, Some(&real), Some("Final answer"), None, None);
    let est2_in = leg2["magpie_estimated"]["prompt_tokens"]
        .as_u64()
        .unwrap_or(0);
    let def2_in = leg2["magpie_deferred"]["prompt_tokens"]
        .as_u64()
        .unwrap_or(0);
    let billed_leg2_in = (leg2["prompt_tokens"].as_u64().unwrap()
        - leg2["prompt_tokens_details"]["cached_tokens"]
            .as_u64()
            .unwrap_or(0))
    .saturating_sub(est2_in)
        + def2_in
        + leg2["prompt_tokens_details"]["cached_tokens"]
            .as_u64()
            .unwrap_or(0);
    assert_eq!(
        billed_leg2_in,
        real.input_tokens + real.cached_read_tokens,
        "terminal leg dual-ledger prompt tokens must reconcile to exact upstream input+cached"
    );

    let models = vec![
        ModelEntry {
            id: "gemini-2.5-pro-high".into(),
            name: "Gemini 2.5 Pro (High)".into(),
        },
        ModelEntry {
            id: "gemini-2.5-pro-low".into(),
            name: "Gemini 2.5 Pro (Low)".into(),
        },
    ];
    assert_eq!(base_models(&models).len(), 1);
    assert_eq!(
        resolve_model(&models, "gemini-2.5-pro", Some("low"))
            .unwrap()
            .id,
        "gemini-2.5-pro-low"
    );

    let tmp = tempdir().expect("tempdir");
    let book = BranchBook::new(tmp.path());
    let msgs = vec![
        json!({ "role": "user", "content": "Hello" }),
        json!({ "role": "assistant", "content": "Hi there" }),
    ];
    let fps = fingerprints(&msgs);
    let chain = chain_of(&fps);
    let legacy = legacy_chain_of(&msgs);
    book.put(BranchRecord {
        session_id: "sess-1".into(),
        items: 2,
        turn_items: Some(2),
        v: Some(2),
        chain: chain[2].clone(),
        reply: "Hi there".into(),
        usage: None,
        model: "gemini-2.5-pro-high".into(),
        backend: Some("acp".into()),
        at: 1_700_000_000_000,
        instructions_fp: None,
        control_plane_fp: None,
        opening: Some("Hello".into()),
        client_session_fp: Some("cfp1".into()),
        kept: None,
        deferred_notices: None,
        archived_at: None,
    });
    let resolved = book
        .resolve(&chain, &legacy, "cfp1", |_| String::new(), |_| false)
        .expect("resolved v2 branch");
    assert_eq!(resolved.session_id, "sess-1");
    book.archive("sess-1");
    assert_eq!(read_archive(tmp.path()).len(), 1);

    let runtime = runtime_of(&[json!({
        "role": "user",
        "content": "<system-reminder>\nAs you answer the user's questions, you can use the following context:\n# Environment\n- Primary working directory: /tmp/bench-ws\nos=darwin\n</system-reminder>\nQuestion"
    })]);
    assert!(runtime.environment.contains("os=darwin"));
    assert_eq!(
        extract_workspace_dir(&runtime.environment).as_deref(),
        Some("/tmp/bench-ws")
    );
    assert_eq!(extract_context_blocks(&msgs).len(), 0);

    let ledger = TaskLedger::new(tmp.path());
    let xml = "<task-notification><task-id>task_42</task-id><status>completed</status><summary>Build green</summary></task-notification>";
    let parsed = parse_task_notification(xml).expect("parse task xml");
    assert_eq!(parsed.task_id, "task_42");
    assert_eq!(parsed.status, "completed");
    let _ = ledger;

    let redacted = redact_trace_payload(&json!({
        "headers": {
            "authorization": "Bearer secret_token_123456",
            "x-api-key": "top_secret_key_abcdef"
        }
    }));
    let s = redacted.to_string();
    assert!(!s.contains("secret_token_123456"));
    assert!(!s.contains("top_secret_key_abcdef"));
}
