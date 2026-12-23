use std::collections::HashSet;
use std::sync::LazyLock;

use molten_core::anchors::tool_text;
use molten_core::history::{capabilities_of, text_fp};
use molten_core::planes::{
    ExecutionPlaneSpec, local_mcp_server_name, strip_plane_keys_from_schema,
};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

static SKILL_NAME_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)^skill([_-]|$)").unwrap());
static AGENT_NAME_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)^(?:agent([_-]|$)|subagent([_-]|$)|create_team_task$)").unwrap()
});

pub fn cp_tool() -> Value {
    json!({
        "name": "harness_control_plane",
        "description": "Read the harness's current control plane and dynamic capability catalog: available tools, sub-agent types (subagent_type definitions), skills catalog, external MCP catalog notices, and system rules. Dynamic capability catalogs are not inlined in the prompt by default; prefer targeted sections to stay compact: {\"section\":\"agents\"} for sub-agent tools & subagent_type definitions, {\"section\":\"skills\"} for the skills catalog, {\"section\":\"mcp\"} for external MCP lazy-loading/catalog notices, {\"section\":\"capabilities\"} for all tools and dynamic catalogs together, {\"section\":\"rules\"} for system rules only, or {\"section\":\"all\"} (default) for everything.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "section": {
                    "type": "string",
                    "enum": ["capabilities", "agents", "skills", "mcp", "rules", "all"]
                }
            }
        }
    })
}

pub fn runtime_tool() -> Value {
    json!({
        "name": "get_runtime_context",
        "description": "Read the latest harness runtime context: the environment block from the conversation head (date, workspace environment, and the currently effective project rules such as agentsMd) or recalled memory from the current message. It is not inlined in the prompt; pass section \"environment\" to load the currently effective rules.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "section": {
                    "type": "string",
                    "enum": ["environment", "memory", "all"]
                }
            }
        }
    })
}

pub fn context_block_tool() -> Value {
    json!({
        "name": "get_context_block",
        "description": "List or read externalized context blocks for this session by block_id (8 KiB JSON pagination). Blocks include `kind`, `scope`, and `label`: `before-compaction` is earlier summarized history or stale pre-compaction file caches; `after-compaction` is the current context window; `volatile` is harness reminders; `system` is the prompt header. Only fetch a specific block when the current task needs an omitted detail; do not scan `before-compaction` caches, `volatile` reminders, or `system` headers (use harness_control_plane with {\"section\":\"agents\"|\"skills\"|\"mcp\"|\"capabilities\"} for subagent/skill/MCP capabilities and get_runtime_context for rules/memory).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "block_id": { "type": "string" },
                "offset": { "type": "number", "minimum": 0 },
                "limit": { "type": "number", "minimum": 32, "maximum": 8192 }
            }
        }
    })
}

pub fn task_result_tool() -> Value {
    json!({
        "name": "task_result",
        "description": "Query background Bash or Agent task status, notification summary, and bounded output_file preview by task_id, agent_id, or tool_call_id. Harness completion notifications arrive on the next harness request/tool round, not while this turn stays blocked; wait=true only performs a bounded short wait (default 15s, max 30s) for already-incoming notifications—do not call wait=true repeatedly in a loop.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "task_id": { "type": "string" },
                "wait": { "type": "boolean" },
                "wait_ms": { "type": "number", "minimum": 0, "maximum": 30000 }
            },
            "required": ["task_id"]
        }
    })
}

pub fn builtin_tools() -> Vec<Value> {
    vec![
        cp_tool(),
        runtime_tool(),
        context_block_tool(),
        task_result_tool(),
    ]
}

pub const CP_TOOL_NAME: &str = "harness_control_plane";
pub const RUNTIME_TOOL_NAME: &str = "get_runtime_context";
pub const CONTEXT_BLOCK_TOOL_NAME: &str = "get_context_block";
pub const TASK_RESULT_TOOL_NAME: &str = "task_result";

pub fn mcp_tools_for(body: &Value) -> Vec<Value> {
    mcp_tools_for_planes(body, &[])
}

pub fn mcp_tools_for_planes(body: &Value, planes: &[ExecutionPlaneSpec]) -> Vec<Value> {
    let choice = body.get("tool_choice");
    if choice.and_then(Value::as_str) == Some("none") {
        return Vec::new();
    }
    let named_filter = choice.and_then(|c| {
        c.as_object().and_then(|o| {
            o.get("function")
                .and_then(|f| f.get("name"))
                .or_else(|| o.get("name"))
                .and_then(Value::as_str)
        })
    });

    let mut mapped = Vec::new();
    if let Some(tools) = body.get("tools").and_then(Value::as_array) {
        for t in tools {
            if t.get("type").and_then(Value::as_str) != Some("function") {
                continue;
            }
            let Some(fn_obj) = t.get("function").and_then(Value::as_object) else {
                continue;
            };
            let Some(name) = fn_obj
                .get("name")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            if let Some(want) = named_filter
                && name != want
            {
                continue;
            }
            let desc = fn_obj
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or("");
            let schema = strip_plane_keys(
                name,
                fn_obj
                    .get("parameters")
                    .cloned()
                    .unwrap_or_else(|| json!({ "type": "object", "properties": {} })),
                planes,
            );
            mapped.push(json!({
                "name": name,
                "description": desc,
                "inputSchema": schema,
            }));
        }
    }

    let existing_names: HashSet<String> = mapped
        .iter()
        .filter_map(|t| t.get("name").and_then(Value::as_str).map(ToOwned::to_owned))
        .collect();
    for b in builtin_tools() {
        let b_name = b.get("name").and_then(Value::as_str).unwrap_or("");
        if !existing_names.contains(b_name) {
            mapped.push(b);
        }
    }
    mapped
}

fn strip_plane_keys(tool_name: &str, schema: Value, planes: &[ExecutionPlaneSpec]) -> Value {
    if planes.is_empty() {
        return schema;
    }
    planes.iter().fold(schema, |acc, plane| {
        strip_plane_keys_from_schema(tool_name, &acc, plane)
    })
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ControlPlaneCounts {
    pub tools: usize,
    pub agents: usize,
    pub skills: usize,
}

#[derive(Debug, Clone, Default)]
pub struct ControlPlaneSnapshot {
    pub text: String,
    pub full_text: String,
    pub capabilities_text: String,
    pub agents_text: String,
    pub skills_text: String,
    pub mcp_text: String,
    pub rules_text: String,
    pub fp: String,
    pub counts: ControlPlaneCounts,
}

fn first_sentence(desc: &str) -> String {
    let collapsed = desc.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.is_empty() {
        return String::new();
    }
    let mut cut_end = collapsed.len();
    let mut chars = collapsed.char_indices().peekable();
    while let Some((idx, ch)) = chars.next() {
        if matches!(ch, '.' | '。' | '!' | '?' | '！' | '？')
            && let Some(&(next_idx, next_ch)) = chars.peek()
            && next_ch.is_whitespace()
        {
            cut_end = next_idx;
            break;
        }
        let _ = idx;
    }
    let sentence = &collapsed[..cut_end];
    let char_count = sentence.chars().count();
    if char_count <= 140 {
        return sentence.to_string();
    }
    let head: String = sentence.chars().take(140).collect();
    if let Some(space_byte) = head.rfind(' ') {
        let space_chars = head[..space_byte].chars().count();
        if space_chars > 84 {
            return format!("{}…", head[..space_byte].trim_end());
        }
    }
    format!("{}…", head.trim_end())
}

pub fn control_plane_for(body: &Value, mcp_only: bool) -> ControlPlaneSnapshot {
    control_plane_for_planes(body, mcp_only, &[])
}

pub fn control_plane_for_planes(
    body: &Value,
    mcp_only: bool,
    planes: &[ExecutionPlaneSpec],
) -> ControlPlaneSnapshot {
    let builtin_names: HashSet<&str> = [
        CP_TOOL_NAME,
        RUNTIME_TOOL_NAME,
        CONTEXT_BLOCK_TOOL_NAME,
        TASK_RESULT_TOOL_NAME,
    ]
    .into_iter()
    .collect();

    let all_tools = mcp_tools_for_planes(body, planes);
    let client_tools: Vec<&Value> = all_tools
        .iter()
        .filter(|t| {
            let name = t.get("name").and_then(Value::as_str).unwrap_or("");
            !builtin_names.contains(name)
        })
        .collect();

    let messages = body
        .get("messages")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let rules = messages
        .iter()
        .filter(|m| {
            let r = m.get("role").and_then(Value::as_str).unwrap_or("");
            r == "system" || r == "developer"
        })
        .map(|m| tool_text(m.get("content").unwrap_or(&Value::Null)))
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("\n\n");

    let mut plain = Vec::new();
    let mut agents = Vec::new();
    let mut skills = Vec::new();
    for t in &client_tools {
        let name = t.get("name").and_then(Value::as_str).unwrap_or("");
        if SKILL_NAME_RE.is_match(name) {
            skills.push(*t);
        } else if AGENT_NAME_RE.is_match(name) {
            agents.push(*t);
        } else {
            plain.push(*t);
        }
    }

    let format_line = |t: &Value| -> String {
        let name = t.get("name").and_then(Value::as_str).unwrap_or("");
        let desc = first_sentence(t.get("description").and_then(Value::as_str).unwrap_or(""));
        if !desc.is_empty() && !desc.eq_ignore_ascii_case(name) {
            format!("- {name}: {desc}")
        } else {
            format!("- {name}")
        }
    };

    let skills_section = if skills.is_empty() {
        String::new()
    } else {
        format!(
            "Skills (invoke when the task matches):\n{}",
            skills
                .iter()
                .map(|t| format_line(t))
                .collect::<Vec<_>>()
                .join("\n")
        )
    };
    let agents_section = if agents.is_empty() {
        String::new()
    } else {
        format!(
            "Sub-agents (delegate multi-step or parallel work):\n{}",
            agents
                .iter()
                .map(|t| format_line(t))
                .collect::<Vec<_>>()
                .join("\n")
        )
    };
    let plain_section = if plain.is_empty() {
        String::new()
    } else {
        format!(
            "Tools:\n{}",
            plain
                .iter()
                .map(|t| format_line(t))
                .collect::<Vec<_>>()
                .join("\n")
        )
    };

    let mut sections = Vec::new();
    if !skills_section.is_empty() {
        sections.push(skills_section.as_str());
    }
    if !agents_section.is_empty() {
        sections.push(agents_section.as_str());
    }
    if !plain_section.is_empty() {
        sections.push(plain_section.as_str());
    }

    let has_external_mcp_list = client_tools
        .iter()
        .any(|t| t.get("name").and_then(Value::as_str) == Some("mcp_list"));
    let capabilities = capabilities_of(messages);

    let top = if mcp_only {
        "File access and execution go through the harness tools in local_mcp. All native agy tools (file, shell, subagent, step/plan) are disabled by hook (except read_file for MCP tool schemas under /antigravity-cli/mcp/); use local_mcp tools only."
    } else {
        "The harness tools are available in local_mcp."
    };

    let mut pointer_parts = vec![
        "Dynamic capability catalogs (subagent_type definitions, skills catalog, and external MCP catalog notices) are not inlined by default.".to_string(),
        format!(
            "Call local_mcp.{CP_TOOL_NAME} on demand to inspect them: {{\"section\":\"agents\"}} for subagent_type definitions, {{\"section\":\"skills\"}} for available skills, {{\"section\":\"mcp\"}} for external MCP catalog notices, {{\"section\":\"capabilities\"}} for all tools and dynamic catalogs together, or {{\"section\":\"all\"}} to include system rules."
        ),
    ];
    if has_external_mcp_list {
        pointer_parts.push(
            "To discover additional external MCP servers connected to the harness, call local_mcp.mcp_list.".to_string(),
        );
    }
    let pointer = pointer_parts.join(" ");

    let text = if client_tools.is_empty() {
        String::new()
    } else {
        format!("{top}\n\n{}\n\n{pointer}", sections.join("\n\n"))
    };
    let rules_text = if rules.is_empty() {
        String::new()
    } else {
        format!("Rules:\n{rules}")
    };

    let mut builtin_lines = vec![
        "Bridge built-in tools in local_mcp:".to_string(),
        format!(
            "- {CP_TOOL_NAME}: inspect targeted dynamic catalogs ({{\"section\":\"agents\"|\"skills\"|\"mcp\"}}), full tools & capabilities ({{\"section\":\"capabilities\"}}), or system rules ({{\"section\":\"rules\"|\"all\"}})."
        ),
        format!(
            "- {RUNTIME_TOOL_NAME}: inspect runtime environment/project rules ({{\"section\":\"environment\"}}) or recalled memory ({{\"section\":\"memory\"}})."
        ),
        format!(
            "- {CONTEXT_BLOCK_TOOL_NAME}: read externalized context blocks by block_id when an omitted detail is needed."
        ),
        format!(
            "- {TASK_RESULT_TOOL_NAME}: inspect or wait for background task results by task_id."
        ),
    ];
    if has_external_mcp_list {
        builtin_lines.push(
            "- External MCP discovery: call local_mcp.mcp_list (then mcp_get/mcp_call) to discover and invoke external MCP tools connected to the harness.".to_string(),
        );
    }
    let builtin_summary = builtin_lines.join("\n");

    let planes_section = if planes.is_empty() {
        String::new()
    } else {
        let lines = planes
            .iter()
            .map(|plane| {
                let server = local_mcp_server_name(&plane.id);
                let desc = plane.description.trim();
                if desc.is_empty() {
                    format!("- {server}")
                } else {
                    format!("- {server}: {desc}")
                }
            })
            .collect::<Vec<_>>()
            .join("\n");
        format!(
            "Execution planes (each local_mcp server exposes the same tools; pick the one whose responsibility matches the task):\n{lines}"
        )
    };

    let join_non_empty = |parts: Vec<String>, fallback: &str| -> String {
        let filtered: Vec<String> = parts.into_iter().filter(|s| !s.is_empty()).collect();
        if filtered.is_empty() {
            fallback.to_string()
        } else {
            filtered.join("\n\n")
        }
    };

    let agents_text = join_non_empty(
        vec![
            agents_section.clone(),
            if capabilities.agents.is_empty() {
                String::new()
            } else {
                format!("Available sub-agent types:\n{}", capabilities.agents)
            },
            if !agents_section.is_empty() && capabilities.agents.is_empty() {
                "No dynamic subagent_type catalog was provided by the harness in this session; inspect the sub-agent tool schema under /antigravity-cli/mcp/.".to_string()
            } else {
                String::new()
            },
        ],
        "No sub-agent tools or dynamic subagent_type catalog are available in this session.",
    );

    let skills_text = join_non_empty(
        vec![
            skills_section.clone(),
            if capabilities.skills.is_empty() {
                String::new()
            } else {
                format!("Available skills catalog:\n{}", capabilities.skills)
            },
            if !skills_section.is_empty() && capabilities.skills.is_empty() {
                "No dynamic skills catalog was provided by the harness in this session.".to_string()
            } else {
                String::new()
            },
        ],
        "No skills tool or dynamic skills catalog are available in this session.",
    );

    let mcp_text = join_non_empty(
        vec![
            if has_external_mcp_list {
                "External MCP discovery: call local_mcp.mcp_list (then mcp_get/mcp_call) to discover and invoke external MCP tools connected to the harness.".to_string()
            } else {
                String::new()
            },
            if capabilities.mcp.is_empty() {
                String::new()
            } else {
                format!("External MCP catalog notices:\n{}", capabilities.mcp)
            },
            if has_external_mcp_list && capabilities.mcp.is_empty() {
                "No deferred external MCP catalog notices were attached by the harness yet; call local_mcp.mcp_list to query live servers.".to_string()
            } else {
                String::new()
            },
            planes_section.clone(),
        ],
        "No external MCP catalog notices or external MCP discovery tools are available in this session.",
    );

    let capabilities_text = join_non_empty(
        vec![
            if client_tools.is_empty() {
                String::new()
            } else {
                format!("Harness control plane:\n{top}\n\n{}", sections.join("\n\n"))
            },
            planes_section,
            if capabilities.all.is_empty() {
                String::new()
            } else {
                format!(
                    "Harness dynamic capabilities (subagent types, skills catalog, external MCP catalogs):\n{}",
                    capabilities.all
                )
            },
            if !client_tools.is_empty() || !capabilities.all.is_empty() {
                builtin_summary
            } else {
                String::new()
            },
        ],
        "",
    );

    let full_text = join_non_empty(vec![rules_text.clone(), capabilities_text.clone()], "");
    let fp = text_fp(&text);

    ControlPlaneSnapshot {
        text,
        full_text,
        capabilities_text,
        agents_text,
        skills_text,
        mcp_text,
        rules_text,
        fp,
        counts: ControlPlaneCounts {
            tools: client_tools.len(),
            agents: agents.len(),
            skills: skills.len(),
        },
    }
}
