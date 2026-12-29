use std::collections::HashSet;
use std::sync::LazyLock;

use molten_core::anchors::tool_text;
use molten_core::history::{capabilities_of, text_fp};
use molten_core::planes::{
    ExecutionPlaneSpec, local_mcp_server_name, strip_plane_keys_from_schema,
};
use regex::{Captures, Regex};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const ACTIVE_PLANE_HEADER: &str = "[Active Execution Plane]";
const ACTIVE_PLANE_BUS: &str = "molten unified MCP (POST /v1/mcp)";
const PLANE_WORKSPACE_PARAM_KEYS: [&str; 4] = ["cwd", "workdir", "workspace_root", "workspace"];

static SKILL_NAME_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)^skill([_-]|$)").unwrap());
static AGENT_NAME_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)^(?:agent([_-]|$)|subagent([_-]|$)|create_team_task$)").unwrap()
});
static CWD_TAG_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"<cwd>([^<]*)</cwd>").unwrap());

pub fn cp_tool() -> Value {
    json!({
        "name": "harness_control_plane",
        "description": "Read the harness's current control plane and dynamic capability catalog: available tools, sub-agent types (subagent_type definitions), skills catalog, external MCP catalog notices, and system rules. Dynamic capability catalogs are not inlined in the prompt by default; prefer targeted sections to stay compact: {\"section\":\"agents\"} for sub-agent tools & subagent_type definitions, {\"section\":\"skills\"} for the skills catalog, {\"section\":\"mcp\"} for external MCP lazy-loading/catalog notices, {\"section\":\"capabilities\"} for all tools and dynamic catalogs together, {\"section\":\"rules\"} for system rules only, or {\"section\":\"all\"} (default) for everything. The unified self-describing molten MCP bus (POST /v1/mcp or `molten mcp`) also exposes Role Adapter deployment blueprints at molten://blueprints, live topology at molten://topology, and pull-mode session sync via molten_session_sync.",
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
        "description": "Read the latest harness runtime context: the environment block from the conversation head (date, workspace environment, and the currently effective project rules such as agentsMd) or recalled memory from the current message. It is not inlined in the prompt; pass section \"environment\" to load the currently effective rules. When the session is bound to a separated execution plane, section \"environment\" reflects that plane's active topology and working directory.",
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

fn effective_plane_workspace_dir<'a>(
    plane: &'a ExecutionPlaneSpec,
    plane_workspace_dir: Option<&'a str>,
) -> Option<&'a str> {
    plane_workspace_dir
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            PLANE_WORKSPACE_PARAM_KEYS.into_iter().find_map(|key| {
                plane
                    .params
                    .get(key)
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })
        })
}

fn is_active_plane_meta_line(line: &str) -> bool {
    let trimmed = line.trim_end_matches('\r');
    trimmed.starts_with("plane_id:")
        || trimmed.starts_with("working_directory:")
        || trimmed.starts_with("bus:")
}

fn strip_active_plane_block(text: &str) -> String {
    let mut kept: Vec<&str> = Vec::new();
    let mut in_block = false;
    for segment in text.split_inclusive('\n') {
        let line = segment.strip_suffix('\n').unwrap_or(segment);
        if in_block {
            if is_active_plane_meta_line(line) || line.trim_end_matches('\r') == ACTIVE_PLANE_HEADER
            {
                continue;
            }
            in_block = false;
            if line.trim().is_empty() && kept.last().is_none_or(|prev| prev.trim().is_empty()) {
                continue;
            }
        } else if line.trim_end_matches('\r') == ACTIVE_PLANE_HEADER {
            in_block = true;
            continue;
        }
        kept.push(segment);
    }
    kept.concat()
}

fn rewrite_env_workspace_dir(text: &str, plane_dir: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for segment in text.split_inclusive('\n') {
        let (line, nl) = match segment.strip_suffix('\n') {
            Some(l) => (l, "\n"),
            None => (segment, ""),
        };
        let (line, cr) = match line.strip_suffix('\r') {
            Some(l) => (l, "\r"),
            None => (line, ""),
        };
        let after_bullet = line.trim_start().trim_start_matches('-').trim_start();
        let lead_len = line.len() - after_bullet.len();
        let rewritten = [
            "Primary working directory:",
            "Working directory:",
            "primary_repo=",
        ]
        .into_iter()
        .find_map(|prefix| after_bullet.strip_prefix(prefix).map(|r| (prefix, r)))
        .and_then(|(label, rest)| {
            let sep_len = rest.len() - rest.trim_start().len();
            let old_dir = &rest[sep_len..];
            (!old_dir.trim().is_empty()).then(|| {
                let mut s =
                    String::with_capacity(lead_len + label.len() + sep_len + plane_dir.len());
                s.push_str(&line[..lead_len]);
                s.push_str(label);
                s.push_str(&rest[..sep_len]);
                s.push_str(plane_dir);
                s
            })
        });
        out.push_str(rewritten.as_deref().unwrap_or(line));
        out.push_str(cr);
        out.push_str(nl);
    }
    if out.contains("<cwd>") && out.contains("</cwd>") {
        out = CWD_TAG_RE
            .replace_all(&out, |caps: &Captures| {
                if caps[1].trim().is_empty() {
                    caps[0].to_string()
                } else {
                    format!("<cwd>{plane_dir}</cwd>")
                }
            })
            .into_owned();
    }
    out
}

/// Synthesizes the authoritative `get_runtime_context` `environment` overlay for a session bound
/// to a separated execution plane.
///
/// Rewrites client-local workspace markers (`Primary working directory:`, `Working directory:`,
/// `<cwd>...</cwd>`, and `primary_repo=`) when an effective plane directory is supplied or found
/// in `plane.params` (`cwd`, `workdir`, `workspace_root`, `workspace`), and idempotently appends
/// (or replaces) the `[Active Execution Plane]` topology block.
pub fn format_plane_environment_overlay(
    base_env: &str,
    plane: &ExecutionPlaneSpec,
    plane_workspace_dir: Option<&str>,
) -> String {
    let plane_id = plane.id.trim();
    let effective_dir = effective_plane_workspace_dir(plane, plane_workspace_dir);
    let block = match effective_dir {
        Some(dir) => format!(
            "{ACTIVE_PLANE_HEADER}\nplane_id: {plane_id}\nworking_directory: {dir}\nbus: {ACTIVE_PLANE_BUS}"
        ),
        None => format!("{ACTIVE_PLANE_HEADER}\nplane_id: {plane_id}\nbus: {ACTIVE_PLANE_BUS}"),
    };
    let cleaned = strip_active_plane_block(base_env);
    let body = match effective_dir {
        Some(dir) => rewrite_env_workspace_dir(&cleaned, dir),
        None => cleaned,
    };
    let trimmed_body = body.trim_end_matches(['\r', '\n']);
    if trimmed_body.trim().is_empty() {
        block
    } else {
        format!("{trimmed_body}\n\n{block}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Map;

    fn plane_with_params(id: &str, pairs: &[(&str, Value)]) -> ExecutionPlaneSpec {
        let mut params = Map::new();
        for (k, v) in pairs {
            params.insert((*k).to_string(), v.clone());
        }
        ExecutionPlaneSpec {
            id: id.to_string(),
            description: String::new(),
            params,
            inject_plane_key: true,
        }
    }

    #[test]
    fn format_plane_environment_overlay_rewrites_all_workspace_markers_and_appends_block() {
        let plane = plane_with_params("c-remote", &[]);
        let base_env = concat!(
            "# Environment\n",
            "  - Primary working directory: /local/a\r\n",
            "  Working directory: /local/b\n",
            "Working directory:   \n",
            "primary_repo=/local/c\n",
            "- primary_repo=/local/d\n",
            "primary_repo= /local/e\n",
            "primary_repo=   \n",
            "Context <cwd>/local/f</cwd> and <cwd> /local/g </cwd> and <cwd></cwd> and <cwd>   </cwd>\n",
            "Note: Working directory: /keep-inline\n",
            "Note: primary_repo=/keep-inline\n",
            "- Shell: /bin/zsh\n",
            "os=darwin\n",
        );

        let out = format_plane_environment_overlay(base_env, &plane, Some("  /remote/$1/ws  "));
        let expected = concat!(
            "# Environment\n",
            "  - Primary working directory: /remote/$1/ws\r\n",
            "  Working directory: /remote/$1/ws\n",
            "Working directory:   \n",
            "primary_repo=/remote/$1/ws\n",
            "- primary_repo=/remote/$1/ws\n",
            "primary_repo= /remote/$1/ws\n",
            "primary_repo=   \n",
            "Context <cwd>/remote/$1/ws</cwd> and <cwd>/remote/$1/ws</cwd> and <cwd></cwd> and <cwd>   </cwd>\n",
            "Note: Working directory: /keep-inline\n",
            "Note: primary_repo=/keep-inline\n",
            "- Shell: /bin/zsh\n",
            "os=darwin\n\n",
            "[Active Execution Plane]\n",
            "plane_id: c-remote\n",
            "working_directory: /remote/$1/ws\n",
            "bus: molten unified MCP (POST /v1/mcp)",
        );
        assert_eq!(out, expected);
    }

    #[test]
    fn format_plane_environment_overlay_injects_block_for_empty_or_whitespace_base_env() {
        let plane = plane_with_params(" c-cold ", &[]);
        let expected = concat!(
            "[Active Execution Plane]\n",
            "plane_id: c-cold\n",
            "working_directory: /srv/cold-ws\n",
            "bus: molten unified MCP (POST /v1/mcp)",
        );

        assert_eq!(
            format_plane_environment_overlay("", &plane, Some("/srv/cold-ws")),
            expected
        );
        assert_eq!(
            format_plane_environment_overlay("   \n\t\r\n", &plane, Some("/srv/cold-ws")),
            expected
        );
    }

    #[test]
    fn format_plane_environment_overlay_falls_back_to_plane_params_workspace_keys_in_order() {
        let base_env = "- Primary working directory: /local/a";

        let with_cwd = plane_with_params(
            "p1",
            &[
                ("cwd", json!(" /from-cwd ")),
                ("workdir", json!("/from-workdir")),
                ("workspace_root", json!("/from-root")),
                ("workspace", json!("/from-workspace")),
            ],
        );
        let out_cwd = format_plane_environment_overlay(base_env, &with_cwd, Some("   "));
        assert!(out_cwd.contains("Primary working directory: /from-cwd"));
        assert!(out_cwd.contains("working_directory: /from-cwd"));

        let out_override =
            format_plane_environment_overlay(base_env, &with_cwd, Some("/from-explicit"));
        assert!(out_override.contains("Primary working directory: /from-explicit"));
        assert!(out_override.contains("working_directory: /from-explicit"));

        let with_workdir = plane_with_params(
            "p2",
            &[
                ("cwd", json!("   ")),
                ("workdir", json!("/from-workdir")),
                ("workspace_root", json!("/from-root")),
            ],
        );
        let out_workdir = format_plane_environment_overlay(base_env, &with_workdir, None);
        assert!(out_workdir.contains("Primary working directory: /from-workdir"));
        assert!(out_workdir.contains("working_directory: /from-workdir"));

        let with_root = plane_with_params(
            "p3",
            &[
                ("cwd", json!(42)),
                ("workdir", json!("")),
                ("workspace_root", json!("/from-root")),
                ("workspace", json!("/from-workspace")),
            ],
        );
        let out_root = format_plane_environment_overlay(base_env, &with_root, None);
        assert!(out_root.contains("Primary working directory: /from-root"));
        assert!(out_root.contains("working_directory: /from-root"));

        let with_workspace = plane_with_params("p4", &[("workspace", json!("/from-workspace"))]);
        let out_ws = format_plane_environment_overlay(base_env, &with_workspace, None);
        assert!(out_ws.contains("Primary working directory: /from-workspace"));
        assert!(out_ws.contains("working_directory: /from-workspace"));
    }

    #[test]
    fn format_plane_environment_overlay_without_effective_dir_omits_working_directory() {
        let plane = plane_with_params("p-nodir", &[("env_tag", json!("prod"))]);
        let base_env = concat!(
            "# Environment\n",
            "- Primary working directory: /local/keep\n",
            "primary_repo=/local/keep\n",
            "<cwd>/local/keep</cwd>",
        );

        let out = format_plane_environment_overlay(base_env, &plane, None);
        let expected = concat!(
            "# Environment\n",
            "- Primary working directory: /local/keep\n",
            "primary_repo=/local/keep\n",
            "<cwd>/local/keep</cwd>\n\n",
            "[Active Execution Plane]\n",
            "plane_id: p-nodir\n",
            "bus: molten unified MCP (POST /v1/mcp)",
        );
        assert_eq!(out, expected);
        assert!(!out.contains("working_directory:"));
        assert_eq!(format_plane_environment_overlay(&out, &plane, None), out);
    }

    #[test]
    fn format_plane_environment_overlay_is_idempotent_and_replaces_existing_blocks() {
        let plane_a = plane_with_params("plane-a", &[]);
        let plane_b = plane_with_params("plane-b", &[]);
        let base_env = "# Environment\n- Primary working directory: /local/a\n";

        let once = format_plane_environment_overlay(base_env, &plane_a, Some("/remote/a"));
        let twice = format_plane_environment_overlay(&once, &plane_a, Some("/remote/a"));
        assert_eq!(once, twice);
        assert_eq!(once.matches("[Active Execution Plane]").count(), 1);

        let switched = format_plane_environment_overlay(&once, &plane_b, Some("/remote/b"));
        assert_eq!(switched.matches("[Active Execution Plane]").count(), 1);
        assert!(!switched.contains("plane-a"));
        assert!(!switched.contains("/remote/a"));
        assert!(switched.contains("Primary working directory: /remote/b"));
        assert!(switched.contains("plane_id: plane-b\nworking_directory: /remote/b"));

        let cleared_dir = format_plane_environment_overlay(&switched, &plane_b, None);
        assert_eq!(cleared_dir.matches("[Active Execution Plane]").count(), 1);
        assert!(!cleared_dir.contains("working_directory:"));
        assert!(cleared_dir.contains("plane_id: plane-b\nbus: molten unified MCP (POST /v1/mcp)"));

        let block_only = concat!(
            "[Active Execution Plane]\n",
            "plane_id: old\n",
            "working_directory: /old\n",
            "bus: molten unified MCP (POST /v1/mcp)",
        );
        assert_eq!(
            format_plane_environment_overlay(block_only, &plane_b, Some("/new")),
            concat!(
                "[Active Execution Plane]\n",
                "plane_id: plane-b\n",
                "working_directory: /new\n",
                "bus: molten unified MCP (POST /v1/mcp)",
            )
        );

        let middle_and_adjacent = concat!(
            "[Active Execution Plane]\n",
            "plane_id: leading\n\n",
            "# Environment\n",
            "- Primary working directory: /local/x\n\n",
            "[Active Execution Plane]\n",
            "plane_id: old-1\n",
            "working_directory: /old-1\n",
            "[Active Execution Plane]\n",
            "plane_id: old-2\n",
            "bus: old-bus\n\n",
            "# Rules\n",
            "keep-me\n",
            "[Active Execution Plane]\n",
            "plane_id: trailing-non-meta\n",
            "custom_line: preserve-me",
        );
        let replaced =
            format_plane_environment_overlay(middle_and_adjacent, &plane_b, Some("/srv/b"));
        assert_eq!(
            replaced,
            concat!(
                "# Environment\n",
                "- Primary working directory: /srv/b\n\n",
                "# Rules\n",
                "keep-me\n",
                "custom_line: preserve-me\n\n",
                "[Active Execution Plane]\n",
                "plane_id: plane-b\n",
                "working_directory: /srv/b\n",
                "bus: molten unified MCP (POST /v1/mcp)",
            )
        );
    }

    #[test]
    fn format_plane_environment_overlay_preserves_non_block_meta_lines_and_exits_block() {
        let plane = plane_with_params("plane-b", &[]);
        let base_env = concat!(
            "# Environment\n",
            "plane_id: before-header\n",
            "working_directory: /keep/before\n",
            "bus: keep-before\n\n\n",
            "[Active Execution Plane]\n",
            "plane_id: old\n",
            "working_directory: /old\n",
            "bus: old-bus\n",
            "custom_line: ends-block\n",
            "plane_id: after-block\n",
            "working_directory: /keep/after\n",
            "bus: keep-after\n",
        );
        let expected = concat!(
            "# Environment\n",
            "plane_id: before-header\n",
            "working_directory: /keep/before\n",
            "bus: keep-before\n\n\n",
            "custom_line: ends-block\n",
            "plane_id: after-block\n",
            "working_directory: /keep/after\n",
            "bus: keep-after\n\n",
            "[Active Execution Plane]\n",
            "plane_id: plane-b\n",
            "working_directory: /srv/b\n",
            "bus: molten unified MCP (POST /v1/mcp)",
        );

        assert_eq!(
            format_plane_environment_overlay(base_env, &plane, Some("/srv/b")),
            expected
        );
    }

    #[test]
    fn cp_tool_and_runtime_tool_preserve_contract_and_expose_self_describing_hints() {
        let cp = cp_tool();
        assert_eq!(cp["name"], json!(CP_TOOL_NAME));
        assert_eq!(
            cp["inputSchema"]["properties"]["section"]["enum"],
            json!(["capabilities", "agents", "skills", "mcp", "rules", "all"])
        );
        let cp_desc = cp["description"].as_str().expect("cp description");
        assert!(cp_desc.starts_with(
            "Read the harness's current control plane and dynamic capability catalog:"
        ));
        for token in [
            "POST /v1/mcp",
            "molten mcp",
            "Role Adapter",
            "molten://blueprints",
            "molten://topology",
            "molten_session_sync",
        ] {
            assert!(
                cp_desc.contains(token),
                "cp_tool description missing {token}: {cp_desc}"
            );
        }

        let rt = runtime_tool();
        assert_eq!(rt["name"], json!(RUNTIME_TOOL_NAME));
        assert_eq!(
            rt["inputSchema"]["properties"]["section"]["enum"],
            json!(["environment", "memory", "all"])
        );
        let rt_desc = rt["description"].as_str().expect("runtime description");
        assert!(rt_desc.starts_with("Read the latest harness runtime context:"));
        assert!(
            rt_desc.contains("pass section \"environment\" to load the currently effective rules.")
        );
        assert!(rt_desc.contains("separated execution plane"));
        assert!(rt_desc.contains("active topology"));
        assert!(rt_desc.contains("working directory"));

        let builtin_names: Vec<String> = builtin_tools()
            .into_iter()
            .map(|t| t["name"].as_str().expect("builtin name").to_string())
            .collect();
        assert_eq!(
            builtin_names,
            vec![
                CP_TOOL_NAME,
                RUNTIME_TOOL_NAME,
                CONTEXT_BLOCK_TOOL_NAME,
                TASK_RESULT_TOOL_NAME,
            ]
        );
    }
}
