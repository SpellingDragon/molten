use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use molten_core::anchors::{
    SuspendedCallMeta, async_tool_args, classify_read_image_followup, ephemeral_kind,
};
use molten_core::history::{
    CLIENT_SESSION_HEADERS, MediaBudgets, PromptBlock, TurnBuildOptions, build_turn,
    client_session_of, conversation_scope, split_runtime,
};
use molten_core::spill::is_non_background_tool;
use regex::Regex;
use serde_json::{Value, json};

struct HarnessContract {
    id: &'static str,
    session_header: &'static str,
    session_value: &'static str,
    ephemeral_samples: &'static [(&'static str, &'static str)],
    system_ephemeral_samples: &'static [(&'static str, &'static str)],
    header_ephemeral_samples: &'static [(&'static str, &'static str, &'static str)],
    quoted_text: &'static str,
    volatile_reminder: &'static str,
    checkpoint_user_text: &'static str,
    long_tool_cases: &'static [(&'static str, &'static str, &'static str)],
    read_image_tool: &'static str,
    read_image_marker: &'static str,
}

const HARNESS_CONTRACTS: &[HarnessContract] = &[
    HarnessContract {
        id: "qoder",
        session_header: "x-session-id",
        session_value: "qoder-contract-session-001",
        ephemeral_samples: &[
            (
                "session-title",
                "Create a concise title for an AI coding-assistant session based on the transcript.",
            ),
            (
                "suggestion",
                "Suggestion engine for an AI assistant's input box. Propose next prompt.",
            ),
            (
                "skill-suggestion",
                "Review this conversation and suggest durable skill improvements.",
            ),
            (
                "session-recap",
                "You are writing a brief session recap for the qoder task monitor.",
            ),
            (
                "compaction",
                "This message is an internal compaction instruction. Summarize the conversation in detail.",
            ),
        ],
        system_ephemeral_samples: &[],
        header_ephemeral_samples: &[],
        quoted_text: "In anchors.rs, explain why strings like `Create a concise title for an AI coding-assistant session` are anchored only at paragraph start.",
        volatile_reminder: "<system-reminder>\n# Environment\nprimary_repo=/workspace/qoder\n</system-reminder>",
        checkpoint_user_text: "This session is being continued from a previous conversation that ran out of context.\nSummary: previous qoder work.",
        long_tool_cases: &[
            (
                r#"{"name":"Agent","inputSchema":{"properties":{"run_in_background":{"type":"boolean"}}}}"#,
                "{}",
                r#"{"run_in_background":true}"#,
            ),
            (
                r#"{"name":"Bash","inputSchema":{"properties":{"timeout":{"type":"number"},"run_in_background":{"type":"boolean"}}}}"#,
                "{}",
                r#"{"timeout":120000}"#,
            ),
        ],
        read_image_tool: "Read",
        read_image_marker: "[Image from Read]",
    },
    HarnessContract {
        id: "dsh",
        session_header: "x-deepseek-harness-session-id",
        session_value: "dsh-contract-session-001",
        ephemeral_samples: &[
            (
                "compaction",
                "You are performing a CONTEXT CHECKPOINT COMPACTION. Please write a detailed summary of the conversation so far.",
            ),
            (
                "session-title",
                "Update the session title from this JSON object: {\"title\":\"\"}",
            ),
            (
                "timeline-report",
                "Write a timeline report for 2026-12-20T17:00:00Z based on the session.",
            ),
        ],
        system_ephemeral_samples: &[(
            "auto-review",
            "REVIEW_POLICY You are the final authorization reviewer for exactly one pending tool call.",
        )],
        header_ephemeral_samples: &[("x-deepseek-harness-compact", "1", "compaction")],
        quoted_text: "In anchors.rs, explain why strings like `You are performing a CONTEXT CHECKPOINT COMPACTION` are anchored only at paragraph start.",
        volatile_reminder: "<system-reminder>\n# Environment\nworkspace_dir=/workspace/dsh\n</system-reminder>",
        checkpoint_user_text: "This is an automatically generated checkpoint condensing an earlier span of the conversation to free up context.\n<compacted-summary>\nSummary: previous dsh work.\n</compacted-summary>\nContinue from the checkpoint.",
        long_tool_cases: &[
            (
                r#"{"name":"workflow","inputSchema":{"properties":{"run_in_background":{"type":"boolean"}}}}"#,
                "{}",
                r#"{"run_in_background":true}"#,
            ),
            (
                r#"{"name":"bash","inputSchema":{"properties":{"timeoutMs":{"type":"number"},"run_in_background":{"type":"boolean"}}}}"#,
                r#"{"timeoutMs":600000}"#,
                r#"{"timeoutMs":120000}"#,
            ),
            (
                r#"{"name":"wait_agent","inputSchema":{"properties":{"timeout_ms":{"type":"number"}}}}"#,
                r#"{"timeout_ms":600000}"#,
                r#"{"timeout_ms":120000}"#,
            ),
            (
                r#"{"name":"job_output","inputSchema":{"properties":{"wait":{"type":"boolean"},"timeout_ms":{"type":"number"}}}}"#,
                r#"{"wait":true,"timeout_ms":600000}"#,
                r#"{"wait":true,"timeout_ms":120000}"#,
            ),
        ],
        read_image_tool: "read_image",
        read_image_marker: "Attached image(s) from tool result:",
    },
];

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("workspace root")
}

fn contracts_by_id() -> BTreeMap<&'static str, &'static HarnessContract> {
    let mut map = BTreeMap::new();
    for contract in HARNESS_CONTRACTS {
        assert!(
            map.insert(contract.id, contract).is_none(),
            "duplicate harness contract id: {}",
            contract.id
        );
    }
    map
}

#[test]
fn harness_contracts_registry_matches_docs_and_index() {
    let root = workspace_root();
    let harnesses_dir = root.join("docs/harnesses");
    let index_doc =
        fs::read_to_string(harnesses_dir.join("README.md")).expect("read docs/harnesses/README.md");
    let link_re = Regex::new(r"\]\(([a-z0-9_-]+)\.md\)").expect("link regex");
    let indexed: BTreeSet<String> = link_re
        .captures_iter(&index_doc)
        .map(|c| c[1].to_string())
        .collect();

    let mut doc_ids = BTreeSet::new();
    for entry in fs::read_dir(&harnesses_dir).expect("read docs/harnesses") {
        let path = entry.expect("dir entry").path();
        let Some(fname) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if fname == "README.md" || !fname.ends_with(".md") {
            continue;
        }
        let id = fname.trim_end_matches(".md").to_string();
        doc_ids.insert(id.clone());
        let doc = fs::read_to_string(&path).expect("read harness doc");
        let mut last_idx = 0usize;
        for heading in [
            "## 1. 接入方式",
            "## 2. 请求特征",
            "## 3. 桥的处理链路",
            "## 4. 校准点",
            "## 5. 验证",
            "## 6. 已知限制",
        ] {
            let idx = doc
                .find(heading)
                .unwrap_or_else(|| panic!("docs/harnesses/{fname} missing heading `{heading}`"));
            assert!(
                idx >= last_idx,
                "docs/harnesses/{fname} heading `{heading}` out of order"
            );
            last_idx = idx;
        }
        assert!(
            doc.contains("```mermaid"),
            "docs/harnesses/{fname} must contain at least one mermaid diagram"
        );
    }

    assert_eq!(
        doc_ids, indexed,
        "docs/harnesses/README.md links must match docs 1:1"
    );
    let contract_ids: BTreeSet<String> = contracts_by_id()
        .keys()
        .map(|id| (*id).to_string())
        .collect();
    assert_eq!(
        contract_ids, doc_ids,
        "harness_contracts.rs entries must match docs/harnesses/*.md 1:1"
    );
    assert!(
        !contract_ids.is_empty(),
        "at least one harness contract is required"
    );
}

#[test]
fn harness_ephemeral_and_quote_immunity_contracts() {
    for contract in HARNESS_CONTRACTS {
        assert!(
            !contract.id.trim().is_empty(),
            "harness id must not be empty"
        );
        assert!(
            !contract.session_header.trim().is_empty() && !contract.session_value.trim().is_empty(),
            "harness `{}` must declare a session header sample",
            contract.id
        );
        assert!(
            !contract.ephemeral_samples.is_empty(),
            "harness `{}` must declare at least one ephemeral sample",
            contract.id
        );
        assert!(
            !contract.quoted_text.trim().is_empty(),
            "harness `{}` must declare a quoted counterexample",
            contract.id
        );
        assert!(
            !contract.volatile_reminder.trim().is_empty(),
            "harness `{}` must declare a volatile reminder sample",
            contract.id
        );
        assert!(
            !contract.checkpoint_user_text.trim().is_empty(),
            "harness `{}` must declare a compaction checkpoint sample",
            contract.id
        );
        assert!(
            !contract.long_tool_cases.is_empty(),
            "harness `{}` must declare at least one long-tool guardrail case",
            contract.id
        );
        assert!(
            !contract.read_image_tool.trim().is_empty()
                && !contract.read_image_marker.trim().is_empty(),
            "harness `{}` must declare read-image follow-up anchors",
            contract.id
        );

        let has_compaction = contract
            .ephemeral_samples
            .iter()
            .any(|(kind, _)| *kind == "compaction")
            || contract
                .header_ephemeral_samples
                .iter()
                .any(|(_, _, kind)| *kind == "compaction");
        assert!(
            has_compaction,
            "harness `{}` must cover compaction",
            contract.id
        );

        for (expected, user_text) in contract.ephemeral_samples {
            let body = json!({
                "messages": [{ "role": "user", "content": user_text }]
            });
            assert_eq!(
                ephemeral_kind(&body, &BTreeMap::new()),
                Some(*expected),
                "harness `{}` ephemeral sample `{expected}` failed for text: {user_text}",
                contract.id
            );
        }

        for (expected, system_text) in contract.system_ephemeral_samples {
            let body = json!({
                "messages": [
                    { "role": "system", "content": system_text },
                    { "role": "user", "content": "Proceed." }
                ]
            });
            assert_eq!(
                ephemeral_kind(&body, &BTreeMap::new()),
                Some(*expected),
                "harness `{}` system ephemeral sample `{expected}` failed",
                contract.id
            );
        }

        for (header_name, header_value, expected) in contract.header_ephemeral_samples {
            let mut headers = BTreeMap::new();
            headers.insert((*header_name).to_string(), (*header_value).to_string());
            let body = json!({
                "messages": [{ "role": "user", "content": "Continue." }]
            });
            assert_eq!(
                ephemeral_kind(&body, &headers),
                Some(*expected),
                "harness `{}` header ephemeral sample `{expected}` failed",
                contract.id
            );
            for false_value in ["", "0", "false", "no", "off"] {
                let mut false_headers = BTreeMap::new();
                false_headers.insert((*header_name).to_string(), false_value.to_string());
                assert_eq!(
                    ephemeral_kind(&body, &false_headers),
                    None,
                    "harness `{}` truthy header guard failed for `{false_value}`",
                    contract.id
                );
            }
        }

        let quoted_body = json!({
            "messages": [{ "role": "user", "content": contract.quoted_text }]
        });
        assert_eq!(
            ephemeral_kind(&quoted_body, &BTreeMap::new()),
            None,
            "harness `{}` quoted ephemeral phrase must stay on the main branch",
            contract.id
        );
    }
}

#[test]
fn harness_session_scope_volatile_reminder_and_tool_guardrails_contracts() {
    let png_data_url = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";

    for contract in HARNESS_CONTRACTS {
        assert!(
            CLIENT_SESSION_HEADERS.contains(&contract.session_header),
            "harness `{}` session header `{}` must be in CLIENT_SESSION_HEADERS",
            contract.id,
            contract.session_header
        );
        let mut headers = BTreeMap::new();
        headers.insert(
            contract.session_header.to_string(),
            contract.session_value.to_string(),
        );
        let body = json!({ "messages": [] });
        assert_eq!(
            client_session_of(&headers, &body),
            contract.session_value,
            "harness `{}` client_session_of mismatch",
            contract.id
        );
        assert_ne!(
            conversation_scope("opening-digest", "fp-a"),
            conversation_scope("opening-digest", "fp-b"),
            "explicit session scopes must isolate identical openings"
        );

        let combined = format!("{}\nFollow up.", contract.volatile_reminder);
        let split = split_runtime(&combined);
        assert_eq!(
            split.body.trim(),
            "Follow up.",
            "harness `{}` volatile reminder must be stripped from body",
            contract.id
        );
        assert!(
            !split.blocks.is_empty(),
            "harness `{}` volatile reminder must be externalized",
            contract.id
        );

        for (tool_json, args_json, expected_json) in contract.long_tool_cases {
            let tool: Value = serde_json::from_str(tool_json).expect("parse tool fixture");
            let args: Value = serde_json::from_str(args_json).expect("parse args fixture");
            let expected: Value =
                serde_json::from_str(expected_json).expect("parse expected fixture");
            let actual = async_tool_args(&tool, &args);
            assert_eq!(
                actual,
                expected,
                "harness `{}` long tool guardrail mismatch for `{}`",
                contract.id,
                tool["name"].as_str().unwrap_or("?")
            );
        }

        let image_calls = vec![
            SuspendedCallMeta {
                index: 0,
                name: contract.read_image_tool.to_string(),
                is_live: true,
            },
            SuspendedCallMeta {
                index: 1,
                name: "Bash".to_string(),
                is_live: true,
            },
        ];
        let image_user = json!({
            "role": "user",
            "content": [
                { "type": "text", "text": contract.read_image_marker },
                { "type": "image_url", "image_url": { "url": png_data_url } }
            ]
        });
        let classified = classify_read_image_followup(
            &image_calls,
            &[image_user],
            4,
            8 * 1024 * 1024,
            12 * 1024 * 1024,
        );
        assert!(
            classified.is_read_image,
            "harness `{}` tool image follow-up must be classified as read_image",
            contract.id
        );
        assert_eq!(
            classified.target_call_index,
            Some(0),
            "harness `{}` read_image target call mismatch",
            contract.id
        );
        assert_eq!(
            classified.direct_blocks.len(),
            1,
            "harness `{}` read_image inline block missing",
            contract.id
        );

        let plain_user = json!({
            "role": "user",
            "content": "Please continue the task."
        });
        let plain = classify_read_image_followup(
            &image_calls,
            &[plain_user],
            4,
            8 * 1024 * 1024,
            12 * 1024 * 1024,
        );
        assert!(
            !plain.is_read_image,
            "harness `{}` plain follow-up must not be classified as read_image",
            contract.id
        );
    }

    for tool in [
        "Read",
        "Read_Image",
        "Grep",
        "Glob",
        "Edit",
        "Write",
        "Str_Replace_Editor",
        "Apply_Patch",
        "WebFetch",
        "WebSearch",
        "read_image",
    ] {
        assert!(
            is_non_background_tool(tool),
            "tool `{tool}` must remain in NON_BG_TOOLS"
        );
    }
    for tool in ["Bash", "Agent", "workflow", "bash"] {
        assert!(
            !is_non_background_tool(tool),
            "tool `{tool}` must not be whitelisted as non-background"
        );
    }
}

#[tokio::test]
async fn harness_compaction_checkpoint_boundary_contract() {
    for contract in HARNESS_CONTRACTS {
        let body = json!({
            "messages": [
                { "role": "user", "content": contract.checkpoint_user_text },
                { "role": "assistant", "content": "Earlier assistant reply." },
                { "role": "user", "content": "Current follow-up request." }
            ]
        });
        let built = build_turn(
            &body,
            &TurnBuildOptions::default(),
            &MediaBudgets::default(),
        )
        .await;
        let text = built
            .blocks
            .iter()
            .filter_map(|block| match block {
                PromptBlock::Text { text } => Some(text.as_str()),
                PromptBlock::Image { .. } => None,
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            text.contains("=== Compaction boundary"),
            "harness `{}` compaction boundary missing; out={text}",
            contract.id
        );
        assert!(
            text.contains("Current follow-up request."),
            "harness `{}` current request lost after compaction boundary",
            contract.id
        );
    }
}
