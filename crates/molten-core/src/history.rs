use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::LazyLock;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use regex::{Captures, Regex};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

pub const PROMPT_SAFE_MAX_BYTES: usize = 32_768;

pub const CLIENT_SESSION_HEADERS: &[&str] = &[
    "x-magpie-session",
    "x-session-id",
    "session-id",
    "session_id",
    "x-conversation-id",
    "x-opencode-session",
    "x-claude-code-session-id",
    "x-deepseek-harness-session-id",
    "x-session-affinity",
];

const RUNTIME_HEADS: &[&str] = &[
    "As you answer the user's questions, you can use the following context:",
    "SessionStart hook additional context:",
];
const MEMORY_HEAD: &str = "UserPromptSubmit hook additional context:";
const RESTORED_SKILLS_HEAD: &str =
    "The following skills were invoked earlier in this session, before the conversation was";
const AGENT_CAPABILITY_HEADS: &[&str] = &[
    "Available agent types for the Agent tool:",
    "New agent types available:",
];
const SKILL_CAPABILITY_HEADS: &[&str] =
    &["The following skills are available for use with the Skill tool"];
const MCP_CAPABILITY_HEADS: &[&str] = &["MCP lazy-loading is active.", "MCP tool catalog update."];
const VOLATILE_HEADS: &[&str] = &["PostToolUse hook additional context"];

const COMPACTION_BOUNDARY_LINE: &str = "=== Compaction boundary (above: earlier history summarized before last compaction; below: previous context window verbatim tail & current window) ===";
const COMPACTION_CONTEXT_BLOCK_GUIDANCE: &str = "Compaction context index: externalized items use [context-block id=...] pointers. No host/workspace or side-effect tools exist here; only the built-in read-only local_mcp_ro.get_context_block pager is available to inspect key blocks within budget before returning plain text only.";

static ANSI_CSI_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\x1b\[[0-9;?]*[ -/]*[@-~]").unwrap());
static TAG_SANITIZE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)<\s*(/?)\s*(system-reminder|task-notification)\b").unwrap());
static BRACKET_SANITIZE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\[\s*(context-block|task-notification|omitted)\b").unwrap());
static ENV_HASH_HEAD_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^#\s*(Environment|Environment update|gitStatus)\b").unwrap());
static MCP_HASH_HEAD_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^#\s*MCP tool catalog update\b").unwrap());
static VOLATILE_HASH_HEAD_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^#\s*(Workspace search routing|Memory system|Memory)\b").unwrap()
});
static RESTORED_READ_NOTE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)^Note:\s+.+\bwas read before the last conversation was summarized\b").unwrap()
});
static COMPACTION_START_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?:^|\n)(This session is being continued from a previous conversation\b|\[earlier conversation truncated for compaction retry\]|This is an automatically generated checkpoint condensing an earlier span of the conversation\b)").unwrap()
});
static TASK_NOTICE_PREAMBLE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\[SYSTEM NOTIFICATION - NOT USER INPUT\]\r?\nThis is an automated background-task event, NOT a message from the user\.\r?\nDo NOT interpret this as user acknowledgement, confirmation, or response to any pending question\.\s*(\[task-notification block=[a-z0-9_-]+\])").unwrap()
});
static TASK_ID_TAG_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)<task-id>([^<\n]+)</task-id>").unwrap());
static STATUS_TAG_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)<status>([^<\n]+)</status>").unwrap());
static CWD_TAG_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"<cwd>([^<]*)</cwd>").unwrap());
static TASK_NOTICE_PTR_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\[task-notification block=[a-z0-9_-]+\]").unwrap());
static INTERRUPTED_USER_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)^\[Request interrupted by user(?:\s+for\s+tool\s+use)?\]$").unwrap()
});
static SYNTHETIC_TOOL_IMAGE_LINE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)^(?:\[(?:From the result of Read\b[^\]]*|Image from Read\b[^\]]*)\]|Attached image\(s\) from tool result:)$").unwrap()
});
static DATA_IMAGE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?is)^data:(image/[a-z0-9.+-]+);base64,(.+)$").unwrap());
static RESTORED_CALL_READ_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"Called the Read tool with the following input:\s*\{[^\n]*?"(?:file_path|filePath|path)"\s*:\s*"([^"]+)""#).unwrap()
});
static RESTORED_NOTE_FILE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)Note:\s+([^\s]+)\s+was read before the last conversation was summarized")
        .unwrap()
});
static COMPACTION_P1_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)^\[earlier conversation truncated for compaction retry\]\s*").unwrap()
});
static COMPACTION_P2_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)^This session is being continued from a previous conversation that ran out of context\.\s*(?:The summary below covers the earlier portion of the conversation\.\s*)?").unwrap()
});
static COMPACTION_P3_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)^This is an automatically generated checkpoint condensing an earlier span of the conversation to free up context\.(?:\s*Treat the captured context as established background and build on it without restating it\.)?(?:\s*Continue the task directly from the messages that follow, without acknowledging this checkpoint\.)?\s*(?:<compacted-summary>\s*)?").unwrap()
});
static LEADING_SLASH_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^(\s*)/").unwrap());

pub fn digest16(s: &str) -> String {
    let mut h = Sha256::new();
    h.update(s.as_bytes());
    let hex_str = hex::encode(h.finalize());
    hex_str[..16].to_string()
}

pub fn text_fp(text: &str) -> String {
    digest16(text)
}

fn utf8_head_bytes(s: &str, max_bytes: usize) -> &str {
    if max_bytes == 0 || s.is_empty() {
        return "";
    }
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

fn utf8_tail_bytes(s: &str, max_bytes: usize) -> &str {
    if max_bytes == 0 || s.is_empty() {
        return "";
    }
    if s.len() <= max_bytes {
        return s;
    }
    let mut start = s.len() - max_bytes;
    while start < s.len() && !s.is_char_boundary(start) {
        start += 1;
    }
    &s[start..]
}

fn utf8_head_tail(s: &str, max_bytes: usize) -> String {
    if max_bytes == 0 {
        return String::new();
    }
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let est_marker = format!("\n…[truncated {} bytes]…\n", s.len());
    if max_bytes <= est_marker.len() + 32 {
        return utf8_tail_bytes(s, max_bytes).to_string();
    }
    let content_budget = max_bytes - est_marker.len();
    let head_budget = (content_budget * 35) / 100;
    let tail_budget = content_budget - head_budget;
    let head = utf8_head_bytes(s, head_budget);
    let tail = utf8_tail_bytes(s, tail_budget);
    if head.len() + tail.len() >= s.len() {
        return s.to_string();
    }
    let marker = format!(
        "\n…[truncated {} bytes]…\n",
        s.len() - head.len() - tail.len()
    );
    let out = format!("{head}{marker}{tail}");
    if out.len() <= max_bytes {
        out
    } else {
        utf8_tail_bytes(s, max_bytes).to_string()
    }
}

fn preview_line(s: &str, max_bytes: usize) -> String {
    let sample_end = s
        .char_indices()
        .nth(512.max(max_bytes * 4))
        .map(|(i, _)| i)
        .unwrap_or(s.len());
    let collapsed = s[..sample_end]
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    utf8_head_bytes(&collapsed, max_bytes).to_string()
}

fn sanitize_single_line(s: &str) -> String {
    let no_ansi = ANSI_CSI_RE.replace_all(s, " ");
    let no_ctrl: String = no_ansi
        .chars()
        .map(|c| {
            let u = c as u32;
            if u <= 0x08 || u == 0x0b || u == 0x0c || (0x0e..=0x1f).contains(&u) || u == 0x7f {
                ' '
            } else {
                c
            }
        })
        .collect();
    let s1 = TAG_SANITIZE_RE.replace_all(&no_ctrl, "($1$2");
    let s2 = BRACKET_SANITIZE_RE.replace_all(&s1, "($1");
    s2.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn join_head_tail_preview(head_str: &str, tail_str: &str, max_bytes: usize) -> String {
    let sep = " … ";
    if max_bytes <= sep.len() + 8 {
        return utf8_head_bytes(head_str, max_bytes).to_string();
    }
    let avail = max_bytes - sep.len();
    let head_budget = avail.div_ceil(2);
    let tail_budget = avail - head_budget;
    let head = utf8_head_bytes(head_str, head_budget).trim_end();
    let tail = utf8_tail_bytes(tail_str, tail_budget).trim_start();
    if tail.is_empty() {
        return utf8_head_bytes(head_str, max_bytes).to_string();
    }
    if head.is_empty() {
        return utf8_tail_bytes(tail_str, max_bytes).to_string();
    }
    let out = format!("{head}{sep}{tail}");
    if out.len() <= max_bytes {
        out
    } else {
        utf8_head_bytes(head_str, max_bytes).to_string()
    }
}

fn head_tail_preview_line(s: &str, max_bytes: usize) -> String {
    if max_bytes == 0 {
        return String::new();
    }
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if trimmed.len() <= 4096 {
        let clean = sanitize_single_line(trimmed);
        if clean.is_empty() {
            return String::new();
        }
        return if clean.len() <= max_bytes {
            clean
        } else {
            join_head_tail_preview(&clean, &clean, max_bytes)
        };
    }
    let head_raw = utf8_head_bytes(trimmed, 2048);
    let tail_raw = utf8_tail_bytes(trimmed, 2048);
    let head = sanitize_single_line(head_raw);
    let tail = sanitize_single_line(tail_raw);
    if head.is_empty() && tail.is_empty() {
        return String::new();
    }
    if tail.is_empty() || head == tail {
        return if head.len() <= max_bytes {
            head
        } else {
            join_head_tail_preview(&head, &head, max_bytes)
        };
    }
    if head.is_empty() {
        return if tail.len() <= max_bytes {
            tail
        } else {
            join_head_tail_preview(&tail, &tail, max_bytes)
        };
    }
    join_head_tail_preview(&head, &tail, max_bytes)
}

fn is_text_part(p: &Value) -> bool {
    let Some(obj) = p.as_object() else {
        return false;
    };
    if !obj.get("text").is_some_and(Value::is_string) {
        return false;
    }
    let ty = obj.get("type").and_then(Value::as_str).unwrap_or("");
    ty.is_empty() || ty == "text" || ty == "input_text" || ty == "output_text"
}

pub fn text_of_content(content: &Value) -> String {
    if let Some(s) = content.as_str() {
        return s.to_string();
    }
    let Some(arr) = content.as_array() else {
        return String::new();
    };
    arr.iter()
        .filter(|p| is_text_part(p))
        .filter_map(|p| p.get("text").and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join("\n")
}

fn canonical_json_str(raw: &str) -> String {
    serde_json::from_str::<Value>(raw)
        .ok()
        .and_then(|v| serde_json::to_string(&v).ok())
        .unwrap_or_else(|| raw.to_string())
}

fn is_multimodal_part_type(ty: &str) -> bool {
    matches!(
        ty,
        "image_url" | "input_image" | "image" | "file" | "input_file" | "input_audio" | "audio"
    )
}

fn part_text(p: &Value) -> String {
    let Some(obj) = p.as_object() else {
        return String::new();
    };
    if is_text_part(p) {
        return obj
            .get("text")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
    }
    let ty = obj.get("type").and_then(Value::as_str).unwrap_or("");
    if ty == "tool_result" || ty == "tool_use" {
        let inner = obj
            .get("content")
            .or_else(|| obj.get("input"))
            .unwrap_or(&Value::Null);
        return text_of_content(inner);
    }
    let tag = if ty.is_empty() { "part" } else { ty };
    let has_payload = obj.iter().any(|(k, v)| k != "type" && !v.is_null());
    if is_multimodal_part_type(ty) || has_payload {
        let ser = serde_json::to_string(p).unwrap_or_default();
        return format!("<{tag}:{}>", digest16(&ser));
    }
    format!("<{tag}>")
}

fn project_parts(m: &Value) -> (&str, String, String) {
    let role = m.get("role").and_then(Value::as_str).unwrap_or("");
    let text = match m.get("content") {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(arr)) => arr.iter().map(part_text).collect::<Vec<_>>().join("\n"),
        _ => String::new(),
    };
    let calls = m
        .get("tool_calls")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .map(|call| {
                    let func = call.get("function");
                    let name = func
                        .and_then(|f| f.get("name"))
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let args_raw = func
                        .and_then(|f| f.get("arguments"))
                        .map(|a| {
                            a.as_str()
                                .map(ToOwned::to_owned)
                                .unwrap_or_else(|| a.to_string())
                        })
                        .unwrap_or_default();
                    format!("{name}:{}", canonical_json_str(&args_raw))
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .unwrap_or_default();
    (role, text, calls)
}

fn rewrite_plane_workspace_text(text: &str, plane_dir: &str) -> String {
    const DOWNSTREAM_PREFIX: &str = "Downstream harness working directory:";
    const DOWNSTREAM_SUFFIX_MARKER: &str = " (resolve all project file paths";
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
            DOWNSTREAM_PREFIX,
            "Primary working directory:",
            "Working directory:",
        ]
        .into_iter()
        .find_map(|prefix| after_bullet.strip_prefix(prefix).map(|r| (prefix, r)))
        .and_then(|(label, rest)| {
            let sep_len = rest.len() - rest.trim_start().len();
            let after_sep = &rest[sep_len..];
            let (old_dir, suffix) = if label == DOWNSTREAM_PREFIX {
                match after_sep.find(DOWNSTREAM_SUFFIX_MARKER) {
                    Some(idx) => (&after_sep[..idx], &after_sep[idx..]),
                    None => (after_sep, ""),
                }
            } else {
                (after_sep, "")
            };
            (!old_dir.trim().is_empty()).then(|| {
                let mut s = String::with_capacity(
                    lead_len + label.len() + sep_len + plane_dir.len() + suffix.len(),
                );
                s.push_str(&line[..lead_len]);
                s.push_str(label);
                s.push_str(&rest[..sep_len]);
                s.push_str(plane_dir);
                s.push_str(suffix);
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

pub fn project(m: &Value) -> String {
    let (role, text, calls) = project_parts(m);
    format!("{role}\0{text}\0{calls}")
}

pub fn project_with_plane_workspace(m: &Value, plane_workspace_dir: Option<&str>) -> String {
    let Some(plane_dir) = plane_workspace_dir.map(str::trim).filter(|s| !s.is_empty()) else {
        return project(m);
    };
    let (role, text, calls) = project_parts(m);
    let rewritten = rewrite_plane_workspace_text(&text, plane_dir);
    format!("{role}\0{rewritten}\0{calls}")
}

fn find_tag(src: &str, tag: &str, from: usize) -> Option<usize> {
    let bytes = src.as_bytes();
    let mut pos = src.get(from..)?.find(tag).map(|i| from + i)?;
    while pos < bytes.len() {
        let quoted = pos > 0 && bytes[pos - 1] == b'`' && bytes.get(pos + tag.len()) == Some(&b'`');
        if quoted {
            let next_from = pos + tag.len();
            pos = src.get(next_from..)?.find(tag).map(|i| next_from + i)?;
            continue;
        }
        return Some(pos);
    }
    None
}

fn replace_balanced_tag<F>(src: &str, open_tag: &str, close_tag: &str, mut on_tag: F) -> String
where
    F: FnMut(&str, &str) -> String,
{
    let Some(first_open) = find_tag(src, open_tag, 0) else {
        return src.to_string();
    };
    let mut next_open = Some(first_open);
    let mut next_close = find_tag(src, close_tag, first_open + open_tag.len());
    if next_close.is_none() {
        return src.to_string();
    }
    let mut open_stack = Vec::new();
    let mut outer: Vec<(usize, usize)> = Vec::new();
    while let Some(c_pos) = next_close {
        if let Some(o_pos) = next_open
            && o_pos < c_pos
        {
            open_stack.push(o_pos);
            let after = o_pos + open_tag.len();
            next_open = find_tag(src, open_tag, after);
            if c_pos < after {
                next_close = find_tag(src, close_tag, after);
            }
        } else {
            let end = c_pos + close_tag.len();
            if let Some(start) = open_stack.pop() {
                while outer.last().is_some_and(|&(s, _)| s > start) {
                    outer.pop();
                }
                outer.push((start, end));
            }
            next_close = find_tag(src, close_tag, end);
            if let Some(o_pos) = next_open
                && o_pos < end
            {
                next_open = find_tag(src, open_tag, end);
            }
        }
    }
    if outer.is_empty() {
        return src.to_string();
    }
    let mut out = String::with_capacity(src.len());
    let mut pos = 0usize;
    for (start, end) in outer {
        if start > pos {
            out.push_str(&src[pos..start]);
        }
        let whole = &src[start..end];
        let inner = &src[start + open_tag.len()..end - close_tag.len()];
        out.push_str(&on_tag(whole, inner));
        pos = end;
    }
    if pos < src.len() {
        out.push_str(&src[pos..]);
    }
    out
}

fn classify_reminder_head(head: &str, is_compaction_msg: bool) -> Option<&'static str> {
    if head.starts_with(MEMORY_HEAD) {
        return Some("memory");
    }
    if RUNTIME_HEADS.iter().any(|h| head.starts_with(h)) || ENV_HASH_HEAD_RE.is_match(head) {
        return Some("environment");
    }
    if head.starts_with(RESTORED_SKILLS_HEAD) {
        return Some("compaction-restored-skills");
    }
    if !is_compaction_msg && RESTORED_READ_NOTE_RE.is_match(head) {
        return Some("compaction-restored-files");
    }
    if AGENT_CAPABILITY_HEADS.iter().any(|h| head.starts_with(h)) {
        return Some("capability-agents");
    }
    if SKILL_CAPABILITY_HEADS.iter().any(|h| head.starts_with(h)) {
        return Some("capability-skills");
    }
    if MCP_CAPABILITY_HEADS.iter().any(|h| head.starts_with(h)) || MCP_HASH_HEAD_RE.is_match(head) {
        return Some("capability-mcp");
    }
    if VOLATILE_HEADS.iter().any(|h| head.starts_with(h)) || VOLATILE_HASH_HEAD_RE.is_match(head) {
        return Some("volatile");
    }
    None
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtractedBlock {
    pub block_id: String,
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub bytes: usize,
    #[serde(skip)]
    pub raw: String,
}

#[derive(Debug, Clone, Default)]
pub struct RawCapabilities {
    pub agents: Vec<String>,
    pub skills: Vec<String>,
    pub mcp: Vec<String>,
    pub all: Vec<String>,
}

#[derive(Debug, Clone, Default)]
pub struct SplitRuntimeResult {
    pub body: String,
    pub environment: String,
    pub memory: String,
    pub capabilities: RawCapabilities,
    pub blocks: Vec<ExtractedBlock>,
}

pub fn split_runtime(src: &str) -> SplitRuntimeResult {
    let mut environment = Vec::new();
    let mut memory = Vec::new();
    let mut capabilities = RawCapabilities::default();
    let mut blocks = Vec::new();
    let is_compaction_msg = COMPACTION_START_RE.is_match(src);

    let after_reminders = replace_balanced_tag(
        src,
        "<system-reminder>",
        "</system-reminder>",
        |whole, inner| {
            let head_sample = utf8_head_bytes(inner, 512).trim_start();
            let head = head_sample.lines().next().unwrap_or("").trim();
            let Some(kind) = classify_reminder_head(head, is_compaction_msg) else {
                return whole.to_string();
            };
            match kind {
                "memory" => memory.push(whole.to_string()),
                "environment" => environment.push(whole.to_string()),
                "capability-agents" => {
                    capabilities.agents.push(whole.to_string());
                    capabilities.all.push(whole.to_string());
                }
                "capability-skills" => {
                    capabilities.skills.push(whole.to_string());
                    capabilities.all.push(whole.to_string());
                }
                "capability-mcp" => {
                    capabilities.mcp.push(whole.to_string());
                    capabilities.all.push(whole.to_string());
                }
                _ => {}
            }
            let is_restored =
                kind == "compaction-restored-skills" || kind == "compaction-restored-files";
            blocks.push(ExtractedBlock {
                block_id: format!("cb-{}", &digest16(whole)[..12]),
                kind: if is_restored {
                    kind.to_string()
                } else {
                    "system-reminder".to_string()
                },
                scope: Some(if is_restored {
                    "before-compaction".to_string()
                } else {
                    "volatile".to_string()
                }),
                label: Some(preview_line(head, 80)),
                bytes: whole.len(),
                raw: whole.to_string(),
            });
            String::new()
        },
    );

    let body_with_tasks = replace_balanced_tag(
        &after_reminders,
        "<task-notification>",
        "</task-notification>",
        |whole, _| {
            let block_id = format!("tn-{}", &digest16(whole)[..12]);
            let tid = TASK_ID_TAG_RE
                .captures(whole)
                .and_then(|c| c.get(1))
                .map(|m| m.as_str().trim());
            let st = STATUS_TAG_RE
                .captures(whole)
                .and_then(|c| c.get(1))
                .map(|m| m.as_str().trim());
            let task_label = match (tid, st) {
                (Some(t), Some(s)) => format!("Task notification {t} ({s})"),
                (Some(t), None) => format!("Task notification {t}"),
                _ => "Background task notification".to_string(),
            };
            blocks.push(ExtractedBlock {
                block_id: block_id.clone(),
                kind: "task-notice".to_string(),
                scope: Some("task".to_string()),
                label: Some(utf8_head_bytes(&task_label, 80).to_string()),
                bytes: whole.len(),
                raw: whole.to_string(),
            });
            format!("[task-notification block={block_id}]")
        },
    );

    let cleaned_body = if !blocks.is_empty() {
        TASK_NOTICE_PREAMBLE_RE
            .replace_all(&body_with_tasks, "$1")
            .trim()
            .to_string()
    } else {
        src.to_string()
    };

    SplitRuntimeResult {
        body: cleaned_body,
        environment: environment.join("\n\n"),
        memory: memory.join("\n\n"),
        capabilities,
        blocks,
    }
}

fn body_content(content: &Value) -> Value {
    match content {
        Value::String(s) => Value::String(split_runtime(s).body),
        Value::Array(arr) => Value::Array(
            arr.iter()
                .map(|p| {
                    if is_text_part(p)
                        && let Some(obj) = p.as_object()
                        && let Some(t) = obj.get("text").and_then(Value::as_str)
                    {
                        let mut next = obj.clone();
                        next.insert("text".to_string(), Value::String(split_runtime(t).body));
                        Value::Object(next)
                    } else {
                        p.clone()
                    }
                })
                .collect(),
        ),
        other => other.clone(),
    }
}

pub fn body_message(m: &Value) -> Value {
    if m.get("role").and_then(Value::as_str) != Some("user") {
        return m.clone();
    }
    let Some(obj) = m.as_object() else {
        return m.clone();
    };
    let mut next = obj.clone();
    if let Some(c) = obj.get("content") {
        next.insert("content".to_string(), body_content(c));
    }
    Value::Object(next)
}

pub fn body_messages(messages: &[Value]) -> Vec<Value> {
    messages
        .iter()
        .filter(|m| {
            let role = m.get("role").and_then(Value::as_str).unwrap_or("");
            role != "system" && role != "developer"
        })
        .cloned()
        .collect()
}

pub fn fingerprints(messages: &[Value]) -> Vec<String> {
    body_messages(messages)
        .iter()
        .map(|m| digest16(&project(&body_message(m))))
        .collect()
}

pub fn chain_of(fps: &[String]) -> Vec<String> {
    let mut out = Vec::with_capacity(fps.len() + 1);
    out.push(digest16(""));
    for f in fps {
        let prev = out.last().unwrap();
        out.push(digest16(&format!("{prev}\0{f}")));
    }
    out
}

pub fn legacy_chain_of(messages: &[Value]) -> Vec<String> {
    let fps: Vec<String> = messages.iter().map(|m| digest16(&project(m))).collect();
    chain_of(&fps)
}

fn contains_ascii_ci(haystack: &str, needle: &str) -> bool {
    let n = needle.as_bytes();
    if n.is_empty() {
        return true;
    }
    haystack
        .as_bytes()
        .windows(n.len())
        .any(|w| w.eq_ignore_ascii_case(n))
}

fn find_tag_ascii_ci(src: &str, tag: &str, from: usize) -> Option<usize> {
    let bytes = src.as_bytes();
    let tag_bytes = tag.as_bytes();
    if tag_bytes.is_empty() || from + tag_bytes.len() > bytes.len() {
        return None;
    }
    let mut cursor = from;
    while let Some(rel) = bytes
        .get(cursor..)?
        .windows(tag_bytes.len())
        .position(|w| w.eq_ignore_ascii_case(tag_bytes))
    {
        let pos = cursor + rel;
        let quoted =
            pos > 0 && bytes[pos - 1] == b'`' && bytes.get(pos + tag_bytes.len()) == Some(&b'`');
        if quoted {
            cursor = pos + tag_bytes.len();
            continue;
        }
        return Some(pos);
    }
    None
}

fn find_balanced_tag_spans_ci(src: &str, open_tag: &str, close_tag: &str) -> Vec<(usize, usize)> {
    let Some(first_open) = find_tag_ascii_ci(src, open_tag, 0) else {
        return Vec::new();
    };
    let mut next_open = Some(first_open);
    let mut next_close = find_tag_ascii_ci(src, close_tag, first_open + open_tag.len());
    if next_close.is_none() {
        return Vec::new();
    }
    let mut open_stack = Vec::new();
    let mut outer: Vec<(usize, usize)> = Vec::new();
    while let Some(c_pos) = next_close {
        if let Some(o_pos) = next_open
            && o_pos < c_pos
        {
            open_stack.push(o_pos);
            let after = o_pos + open_tag.len();
            next_open = find_tag_ascii_ci(src, open_tag, after);
            if c_pos < after {
                next_close = find_tag_ascii_ci(src, close_tag, after);
            }
        } else {
            let end = c_pos + close_tag.len();
            if let Some(start) = open_stack.pop() {
                while outer.last().is_some_and(|&(s, _)| s > start) {
                    outer.pop();
                }
                outer.push((start, end));
            }
            next_close = find_tag_ascii_ci(src, close_tag, end);
            if let Some(o_pos) = next_open
                && o_pos < end
            {
                next_open = find_tag_ascii_ci(src, open_tag, end);
            }
        }
    }
    outer
}

pub fn extract_trailing_tool_task_notifications(raw: &str) -> (String, Vec<ExtractedBlock>) {
    const SYSTEM_NOTIFICATION_MARKER: &str = "[SYSTEM NOTIFICATION - NOT USER INPUT]";
    const SR_OPEN_TAG: &str = "<system-reminder>";
    const SR_CLOSE_TAG: &str = "</system-reminder>";
    const TN_OPEN_TAG: &str = "<task-notification>";
    const TN_CLOSE_TAG: &str = "</task-notification>";

    let reminder_spans = find_balanced_tag_spans_ci(raw, SR_OPEN_TAG, SR_CLOSE_TAG);
    if reminder_spans.is_empty() {
        return (raw.to_string(), Vec::new());
    }
    let mut cursor = raw.trim_end().len();
    let mut removed_groups: Vec<((usize, usize), Vec<ExtractedBlock>)> = Vec::new();
    for &(start, end) in reminder_spans.iter().rev() {
        if end > cursor || !raw[end..cursor].trim().is_empty() {
            break;
        }
        let inner = &raw[start + SR_OPEN_TAG.len()..end - SR_CLOSE_TAG.len()];
        let tn_spans = find_balanced_tag_spans_ci(inner, TN_OPEN_TAG, TN_CLOSE_TAG);
        if !tn_spans.is_empty()
            && contains_ascii_ci(&inner[..tn_spans[0].0], SYSTEM_NOTIFICATION_MARKER)
        {
            let mut valid_blocks = Vec::new();
            for (ts, te) in tn_spans {
                let whole = &inner[ts..te];
                let tid = TASK_ID_TAG_RE
                    .captures(whole)
                    .and_then(|c| c.get(1))
                    .map(|m| m.as_str().trim())
                    .filter(|s| !s.is_empty());
                let st = STATUS_TAG_RE
                    .captures(whole)
                    .and_then(|c| c.get(1))
                    .map(|m| m.as_str().trim())
                    .filter(|s| !s.is_empty());
                if let (Some(t), Some(s)) = (tid, st) {
                    let task_label = format!("Task notification {t} ({s})");
                    valid_blocks.push(ExtractedBlock {
                        block_id: format!("tn-{}", &digest16(whole)[..12]),
                        kind: "task-notice".to_string(),
                        scope: Some("task".to_string()),
                        label: Some(utf8_head_bytes(&task_label, 80).to_string()),
                        bytes: whole.len(),
                        raw: whole.to_string(),
                    });
                }
            }
            if !valid_blocks.is_empty() {
                removed_groups.push(((start, end), valid_blocks));
            }
        }
        cursor = start;
    }
    if removed_groups.is_empty() {
        return (raw.to_string(), Vec::new());
    }
    removed_groups.reverse();

    let mut clean = String::with_capacity(raw.len());
    let mut notices = Vec::new();
    let mut pos = 0usize;
    let mut after_removed = false;
    for ((start, end), mut blocks) in removed_groups {
        let seg = &raw[pos..start];
        if after_removed {
            let seg_trimmed = seg.trim_start();
            if !seg_trimmed.is_empty() {
                let trimmed_len = clean.trim_end().len();
                clean.truncate(trimmed_len);
                if !clean.is_empty() {
                    clean.push('\n');
                }
                clean.push_str(seg_trimmed);
            }
        } else {
            clean.push_str(seg);
        }
        notices.append(&mut blocks);
        pos = end;
        after_removed = true;
    }
    let tail_trimmed = raw[pos..].trim_start();
    let trimmed_len = clean.trim_end().len();
    clean.truncate(trimmed_len);
    if !tail_trimmed.is_empty() {
        if !clean.is_empty() {
            clean.push('\n');
        }
        clean.push_str(tail_trimmed);
    }
    (clean, notices)
}

pub fn extract_context_blocks(messages: &[Value]) -> Vec<ExtractedBlock> {
    let mut order = Vec::new();
    let mut seen = HashMap::new();
    let mut push_block = |blk: ExtractedBlock| {
        if !seen.contains_key(&blk.block_id) {
            order.push(blk.block_id.clone());
            seen.insert(blk.block_id.clone(), blk);
        }
    };
    for m in body_messages(messages) {
        match m.get("role").and_then(Value::as_str) {
            Some("user") => match m.get("content") {
                Some(Value::String(s)) => {
                    for blk in split_runtime(s).blocks {
                        push_block(blk);
                    }
                }
                Some(Value::Array(arr)) => {
                    for p in arr {
                        if is_text_part(p)
                            && let Some(t) = p.get("text").and_then(Value::as_str)
                        {
                            for blk in split_runtime(t).blocks {
                                push_block(blk);
                            }
                        }
                    }
                }
                _ => {}
            },
            Some("tool") => {
                if let Some(content) = m.get("content") {
                    let text = text_of_content(content);
                    if !text.is_empty() {
                        let (_, blocks) = extract_trailing_tool_task_notifications(&text);
                        for blk in blocks {
                            push_block(blk);
                        }
                    }
                }
            }
            _ => {}
        }
    }
    order
        .into_iter()
        .filter_map(|id| seen.remove(&id))
        .collect()
}

fn is_pure_system_reminder_text(text: &str) -> bool {
    let trimmed = text.trim();
    if trimmed.is_empty() || !trimmed.contains("<system-reminder>") {
        return false;
    }
    replace_balanced_tag(
        trimmed,
        "<system-reminder>",
        "</system-reminder>",
        |_, _| String::new(),
    )
    .trim()
    .is_empty()
}

fn has_user_media_part(content: &Value) -> bool {
    content.as_array().is_some_and(|arr| {
        arr.iter().any(|p| {
            p.get("type").and_then(Value::as_str).is_some_and(|t| {
                matches!(
                    t,
                    "image_url"
                        | "input_image"
                        | "image"
                        | "input_audio"
                        | "audio"
                        | "file"
                        | "input_file"
                )
            })
        })
    })
}

fn strip_task_pointers(body: &str) -> String {
    TASK_NOTICE_PTR_RE.replace_all(body, "").trim().to_string()
}

pub fn has_real_user_text(m: &Value) -> bool {
    if m.get("role").and_then(Value::as_str) != Some("user") {
        return false;
    }
    let content = m.get("content").unwrap_or(&Value::Null);
    if has_user_media_part(content) {
        return true;
    }
    let raw = text_of_content(content);
    !strip_task_pointers(&split_runtime(&raw).body).is_empty()
}

fn is_synthetic_followup_user(
    msg: &Value,
    parsed: &SplitRuntimeResult,
    prev_msg: Option<&Value>,
) -> bool {
    let plain = strip_task_pointers(&parsed.body);
    let content = msg.get("content").unwrap_or(&Value::Null);
    if has_user_media_part(content) {
        if prev_msg.and_then(|p| p.get("role")).and_then(Value::as_str) != Some("tool") {
            return false;
        }
        if plain.is_empty() {
            return true;
        }
        let lines: Vec<&str> = plain
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .collect();
        return !lines.is_empty()
            && lines
                .iter()
                .all(|l| SYNTHETIC_TOOL_IMAGE_LINE_RE.is_match(l));
    }
    plain.is_empty() || INTERRUPTED_USER_RE.is_match(&plain)
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RuntimeContext {
    pub environment: String,
    pub memory: String,
}

pub fn extract_workspace_dir(env_text: &str) -> Option<String> {
    for raw_line in env_text.lines() {
        let line = raw_line.trim().trim_start_matches('-').trim();
        for prefix in ["Primary working directory:", "Working directory:"] {
            if let Some(rest) = line.strip_prefix(prefix) {
                let dir = rest.trim();
                if !dir.is_empty() {
                    return Some(dir.to_string());
                }
            }
        }
    }
    if let Some(start) = env_text.find("<cwd>")
        && let Some(end_rel) = env_text[start + 5..].find("</cwd>")
    {
        let dir = env_text[start + 5..start + 5 + end_rel].trim();
        if !dir.is_empty() {
            return Some(dir.to_string());
        }
    }
    None
}

pub fn runtime_of(messages: &[Value]) -> RuntimeContext {
    let users: Vec<(usize, &Value)> = messages
        .iter()
        .enumerate()
        .filter(|(_, m)| m.get("role").and_then(Value::as_str) == Some("user"))
        .collect();
    if users.is_empty() {
        return RuntimeContext::default();
    }
    let parsed_users: Vec<SplitRuntimeResult> = users
        .iter()
        .map(|(_, m)| split_runtime(&text_of_content(m.get("content").unwrap_or(&Value::Null))))
        .collect();

    let head_env = parsed_users[0].environment.clone();
    let mut latest_update_env = String::new();
    for item in parsed_users.iter().skip(1).rev() {
        if !item.environment.is_empty() {
            latest_update_env = item.environment.clone();
            break;
        }
    }

    let mut memory = String::new();
    for i in (0..users.len()).rev() {
        if !parsed_users[i].memory.is_empty() {
            memory = parsed_users[i].memory.clone();
            break;
        }
        let (msg_idx, msg) = users[i];
        let prev = (msg_idx > 0).then(|| &messages[msg_idx - 1]);
        if !is_synthetic_followup_user(msg, &parsed_users[i], prev) {
            break;
        }
    }

    let mut envs = Vec::new();
    if !head_env.is_empty() {
        envs.push(head_env.clone());
    }
    if !latest_update_env.is_empty() && latest_update_env != head_env {
        envs.push(latest_update_env);
    }

    RuntimeContext {
        environment: envs.join("\n\n"),
        memory,
    }
}

#[derive(Debug, Clone, Default)]
pub struct CapabilitiesCatalog {
    pub agents: String,
    pub skills: String,
    pub mcp: String,
    pub all: String,
}

pub fn capabilities_of(messages: &[Value]) -> CapabilitiesCatalog {
    let mut seen_agents = HashSet::new();
    let mut seen_skills = HashSet::new();
    let mut seen_mcp = HashSet::new();
    let mut seen_all = HashSet::new();
    let mut out_agents = Vec::new();
    let mut out_skills = Vec::new();
    let mut out_mcp = Vec::new();
    let mut out_all = Vec::new();

    let mut ingest = |caps: RawCapabilities| {
        for blk in caps.agents {
            if seen_agents.insert(blk.clone()) {
                out_agents.push(blk);
            }
        }
        for blk in caps.skills {
            if seen_skills.insert(blk.clone()) {
                out_skills.push(blk);
            }
        }
        for blk in caps.mcp {
            if seen_mcp.insert(blk.clone()) {
                out_mcp.push(blk);
            }
        }
        for blk in caps.all {
            if seen_all.insert(blk.clone()) {
                out_all.push(blk);
            }
        }
    };

    for m in body_messages(messages) {
        if m.get("role").and_then(Value::as_str) != Some("user") {
            continue;
        }
        match m.get("content") {
            Some(Value::String(s)) => ingest(split_runtime(s).capabilities),
            Some(Value::Array(arr)) => {
                for p in arr {
                    if is_text_part(p)
                        && let Some(t) = p.get("text").and_then(Value::as_str)
                    {
                        ingest(split_runtime(t).capabilities);
                    }
                }
            }
            _ => {}
        }
    }

    CapabilitiesCatalog {
        agents: out_agents.join("\n\n"),
        skills: out_skills.join("\n\n"),
        mcp: out_mcp.join("\n\n"),
        all: out_all.join("\n\n"),
    }
}

pub fn opening_of(messages: &[Value]) -> String {
    if let Some(first_user) = messages
        .iter()
        .find(|m| m.get("role").and_then(Value::as_str) == Some("user"))
    {
        digest16(&project(first_user))
    } else {
        let joined = messages
            .iter()
            .map(project)
            .collect::<Vec<_>>()
            .join("\x01");
        digest16(&joined)
    }
}

pub fn client_session_of(headers: &BTreeMap<String, String>, body: &Value) -> String {
    for &h in CLIENT_SESSION_HEADERS {
        if let Some(val) = headers.get(h) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return trimmed.chars().take(128).collect();
            }
        }
    }
    for key in ["prompt_cache_key", "promptCacheKey", "user"] {
        if let Some(v) = body.get(key).and_then(Value::as_str) {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                return trimmed.chars().take(128).collect();
            }
        }
    }
    if let Some(user_id) = body
        .get("metadata")
        .and_then(|m| m.get("user_id"))
        .and_then(Value::as_str)
    {
        let trimmed = user_id.trim();
        if trimmed.starts_with('{')
            && let Ok(Value::Object(map)) = serde_json::from_str::<Value>(trimmed)
        {
            for key in ["session_id", "sessionId"] {
                if let Some(sid) = map.get(key).and_then(Value::as_str) {
                    let sid = sid.trim();
                    if !sid.is_empty() {
                        return sid.chars().take(128).collect();
                    }
                }
            }
            return String::new();
        }
        if let Some((_, tail)) = trimmed.rsplit_once("_session_") {
            let sid = tail.trim();
            if !sid.is_empty() {
                return sid.chars().take(128).collect();
            }
        }
    }
    String::new()
}

/// Scans only the trailing contiguous `role == "tool"` messages (newest first)
/// for a word-bounded `mgraft_<24 lowercase hex>` token, returning the last valid
/// token found in the newest matching tool message.
pub fn extract_trailing_tool_graft_token(messages: &[Value]) -> Option<String> {
    const PREFIX: &str = "mgraft_";
    const HEX_LEN: usize = 24;
    let is_word = |b: u8| b.is_ascii_alphanumeric() || b == b'_';

    for msg in messages.iter().rev() {
        if msg.get("role").and_then(Value::as_str) != Some("tool") {
            break;
        }
        let text = text_of_content(msg.get("content").unwrap_or(&Value::Null));
        let bytes = text.as_bytes();
        for (start, _) in text.rmatch_indices(PREFIX) {
            if start > 0 && is_word(bytes[start - 1]) {
                continue;
            }
            let hex_start = start + PREFIX.len();
            let end = hex_start + HEX_LEN;
            if end > bytes.len() {
                continue;
            }
            if !bytes[hex_start..end]
                .iter()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(b))
            {
                continue;
            }
            if end < bytes.len() && is_word(bytes[end]) {
                continue;
            }
            return Some(text[start..end].to_string());
        }
    }
    None
}

pub fn conversation_scope(opening: &str, client_session_fp: &str) -> String {
    if client_session_fp.is_empty() {
        opening.to_string()
    } else {
        format!("{opening}:{client_session_fp}")
    }
}

pub fn escape_leading_slash(text: &str) -> String {
    if LEADING_SLASH_RE.is_match(text) {
        LEADING_SLASH_RE
            .replace(text, |caps: &Captures| format!("{}\u{200b}/", &caps[1]))
            .into_owned()
    } else {
        text.to_string()
    }
}

fn clip_chars(s: &str, max_chars: usize) -> String {
    let count = s.chars().count();
    if count > max_chars {
        let prefix: String = s.chars().take(max_chars).collect();
        format!("{prefix}…(truncated)")
    } else {
        s.to_string()
    }
}

fn describe_action(name: &str, args: &Value) -> String {
    let n = name.to_ascii_lowercase();
    let get_str = |keys: &[&str]| -> String {
        for &k in keys {
            if let Some(s) = args.get(k).and_then(Value::as_str)
                && !s.is_empty()
            {
                return s.to_string();
            }
        }
        String::new()
    };

    if ["bash", "shell", "command", "terminal", "exec"]
        .iter()
        .any(|k| n.contains(k))
    {
        let cmd = get_str(&["command", "cmd", "script", "input"]);
        return format!("You ran: `{}`", clip_chars(&cmd, 300));
    }
    if ["read", "cat", "view", "open"]
        .iter()
        .any(|k| n.contains(k))
    {
        let p = get_str(&["file_path", "filePath", "path", "file", "uri"]);
        return format!("You read {}", if p.is_empty() { "a file" } else { &p });
    }
    if n.contains("glob") {
        let pat = clip_chars(&get_str(&["pattern"]), 120);
        let p = get_str(&["path"]);
        let suffix = if p.is_empty() {
            String::new()
        } else {
            format!(" in {p}")
        };
        return format!("You listed files matching `{pat}`{suffix}");
    }
    if ["grep", "search", "find"].iter().any(|k| n.contains(k)) {
        let pat = clip_chars(&get_str(&["pattern", "query"]), 120);
        let p = get_str(&["path"]);
        let suffix = if p.is_empty() {
            String::new()
        } else {
            format!(" in {p}")
        };
        return format!("You searched for `{pat}`{suffix}");
    }
    if ["write", "edit", "replace", "patch", "create"]
        .iter()
        .any(|k| n.contains(k))
    {
        let p = get_str(&["file_path", "filePath", "path", "file"]);
        return format!("You edited {}", if p.is_empty() { "a file" } else { &p });
    }
    if ["list", "ls", "dir"].iter().any(|k| n.contains(k)) {
        let p = get_str(&["path", "dir"]);
        return format!(
            "You listed {}",
            if p.is_empty() { "a directory" } else { &p }
        );
    }
    if ["web", "fetch", "http"].iter().any(|k| n.contains(k)) {
        let u = get_str(&["url", "uri"]);
        return format!("You fetched {}", if u.is_empty() { "a page" } else { &u });
    }
    "You performed an action".to_string()
}

fn is_restored_artifact_head(head: &str) -> bool {
    head.starts_with("Called the Read tool with the following input:")
        || head.starts_with("Result of calling the Read tool:")
        || RESTORED_READ_NOTE_RE.is_match(head)
        || head.starts_with(RESTORED_SKILLS_HEAD)
}

fn summarize_restored_artifacts(raw: &str) -> String {
    let mut files = Vec::new();
    let mut seen = HashSet::new();
    let mut push_file = |p: &str| {
        let trimmed = p.trim();
        if trimmed.is_empty() {
            return;
        }
        let base = trimmed.rsplit('/').next().unwrap_or(trimmed);
        if seen.insert(base.to_string()) {
            files.push(base.to_string());
        }
    };
    for caps in RESTORED_CALL_READ_RE.captures_iter(raw) {
        if let Some(m) = caps.get(1) {
            push_file(m.as_str());
        }
    }
    for caps in RESTORED_NOTE_FILE_RE.captures_iter(raw) {
        if let Some(m) = caps.get(1) {
            push_file(m.as_str());
        }
    }
    let has_skills = raw
        .to_ascii_lowercase()
        .contains("the following skills were invoked earlier in this session");
    let mut parts = Vec::new();
    if !files.is_empty() {
        let shown = files.iter().take(5).cloned().collect::<Vec<_>>().join(", ");
        let trail = if files.len() > 5 { ", …" } else { "" };
        let plural = if files.len() == 1 { "" } else { "s" };
        parts.push(format!("{} file{plural}: {shown}{trail}", files.len()));
    }
    if has_skills {
        parts.push("invoked skills".to_string());
    }
    if parts.is_empty() {
        "Pre-compaction restored context".to_string()
    } else {
        format!("Pre-compaction restored context ({})", parts.join("; "))
    }
}

fn compaction_summary_preview(summary_raw: &str, max_bytes: usize) -> String {
    let sample = utf8_head_bytes(summary_raw, 2048).trim();
    let s1 = COMPACTION_P1_RE.replace(sample, "");
    let s2 = COMPACTION_P2_RE.replace(&s1, "");
    let s3 = COMPACTION_P3_RE.replace(&s2, "");
    let target = if s3.trim().is_empty() {
        summary_raw
    } else {
        &s3
    };
    preview_line(target, max_bytes)
}

struct SplitCompaction {
    summary_raw: String,
    restored_raw: String,
    restored_label: String,
}

fn split_compaction_message(src: &str) -> Option<SplitCompaction> {
    let mut match_pos: Option<usize> = None;
    for m in COMPACTION_START_RE.find_iter(src) {
        let start = if m.as_str().starts_with('\n') {
            m.start() + 1
        } else {
            m.start()
        };
        let before = src[..start].trim();
        if before.is_empty() {
            match_pos = Some(start);
            break;
        }
        if before.starts_with("<system-reminder>") && before.ends_with("</system-reminder>") {
            let first_inner = before["<system-reminder>".len()..]
                .trim_start()
                .lines()
                .next()
                .unwrap_or("")
                .trim();
            if is_restored_artifact_head(first_inner) {
                match_pos = Some(start);
            }
        }
    }
    let pos = match_pos?;
    let prefix = src[..pos].trim();
    let mut restored_chunks = Vec::new();
    if !prefix.is_empty() {
        restored_chunks.push(prefix.to_string());
    }
    let summary = replace_balanced_tag(
        src[pos..].trim(),
        "<system-reminder>",
        "</system-reminder>",
        |whole, inner| {
            let head = inner.trim_start().lines().next().unwrap_or("").trim();
            if !is_restored_artifact_head(head) {
                return whole.to_string();
            }
            restored_chunks.push(whole.to_string());
            String::new()
        },
    )
    .trim()
    .to_string();

    let restored_raw = restored_chunks.join("\n\n");
    let restored_label = if restored_raw.is_empty() {
        String::new()
    } else {
        summarize_restored_artifacts(&restored_raw)
    };
    Some(SplitCompaction {
        summary_raw: if summary.is_empty() {
            src.to_string()
        } else {
            summary
        },
        restored_raw,
        restored_label,
    })
}

#[derive(Debug, Clone)]
struct CandidateImage {
    mime_type: String,
    data: String,
    bytes: usize,
}

fn parse_data_image(url: &str) -> Option<CandidateImage> {
    let caps = DATA_IMAGE_RE.captures(url.trim())?;
    let mime = caps.get(1)?.as_str().to_ascii_lowercase();
    let data: String = caps
        .get(2)?
        .as_str()
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect();
    if data.is_empty() {
        return None;
    }
    let bytes = (data.len() * 3) / 4;
    Some(CandidateImage {
        mime_type: mime,
        data,
        bytes,
    })
}

async fn fetch_remote_image(url: &str, max_bytes: usize) -> Option<CandidateImage> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(8))
        .build()
        .ok()?;
    let res = client.get(url).send().await.ok()?;
    if !res.status().is_success() {
        return None;
    }
    let ct = res
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if !matches!(
        ct.as_str(),
        "image/png" | "image/jpeg" | "image/gif" | "image/webp"
    ) {
        return None;
    }
    let bytes = res.bytes().await.ok()?;
    if bytes.is_empty() || bytes.len() > max_bytes {
        return None;
    }
    Some(CandidateImage {
        mime_type: ct,
        data: BASE64_STD.encode(&bytes),
        bytes: bytes.len(),
    })
}

async fn take_media(
    content: &Value,
    candidates: &mut Vec<CandidateImage>,
    budgets: &MediaBudgets,
) -> (Vec<usize>, Vec<String>) {
    let mut marks = Vec::new();
    let mut notes = Vec::new();
    let Some(arr) = content.as_array() else {
        return (marks, notes);
    };
    for part in arr {
        let Some(obj) = part.as_object() else {
            continue;
        };
        let ty = obj.get("type").and_then(Value::as_str).unwrap_or("");
        match ty {
            "image_url" | "input_image" | "image" => {
                let url_opt = obj
                    .get("image_url")
                    .and_then(|v| v.as_str().or_else(|| v.get("url").and_then(Value::as_str)))
                    .or_else(|| obj.get("url").and_then(Value::as_str));
                let mut img = url_opt.and_then(parse_data_image);
                if img.is_none()
                    && let Some(src) = obj.get("source")
                    && src.get("type").and_then(Value::as_str) == Some("base64")
                    && let (Some(mime), Some(d)) = (
                        src.get("media_type").and_then(Value::as_str),
                        src.get("data").and_then(Value::as_str),
                    )
                {
                    let clean: String = d.chars().filter(|c| !c.is_whitespace()).collect();
                    if !clean.is_empty() {
                        img = Some(CandidateImage {
                            mime_type: mime.to_ascii_lowercase(),
                            bytes: (clean.len() * 3) / 4,
                            data: clean,
                        });
                    }
                }
                if img.is_none()
                    && let Some(u) = url_opt
                    && (u.starts_with("http://") || u.starts_with("https://"))
                {
                    img = fetch_remote_image(u, budgets.max_image_bytes).await;
                }
                if let Some(valid) = img {
                    marks.push(candidates.len());
                    candidates.push(valid);
                } else {
                    notes.push("(an image in this message could not be passed)".to_string());
                }
            }
            "input_audio" | "audio" => {
                notes.push("(an audio clip in this message could not be passed)".to_string());
            }
            "file" | "input_file" => {
                notes.push("(a file in this message could not be passed)".to_string());
            }
            _ => {}
        }
    }
    (marks, notes)
}

#[derive(Debug, Clone, Copy)]
pub struct MediaBudgets {
    pub max_latest_images: usize,
    pub max_image_bytes: usize,
    pub max_turn_media_bytes: usize,
}

impl Default for MediaBudgets {
    fn default() -> Self {
        Self {
            max_latest_images: 4,
            max_image_bytes: 8 * 1024 * 1024,
            max_turn_media_bytes: 12 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum PromptBlock {
    Text {
        text: String,
    },
    #[serde(rename_all = "camelCase")]
    Image {
        mime_type: String,
        data: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DroppedBlockMeta {
    pub block_id: String,
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    pub bytes: usize,
}

#[derive(Debug, Clone, Default)]
pub struct TurnBuildStats {
    pub sent: usize,
    pub images: usize,
    pub bytes: usize,
    pub dropped_blocks: Vec<DroppedBlockMeta>,
    pub prompt_oversize: bool,
}

#[derive(Debug, Clone)]
pub struct BuiltTurn {
    pub blocks: Vec<PromptBlock>,
    pub stats: TurnBuildStats,
    pub instructions_fp: String,
    pub control_plane_fp: String,
    pub extracted_blocks: Vec<ExtractedBlock>,
}

#[derive(Debug, Clone)]
pub struct TurnBuildOptions {
    pub first: bool,
    pub start: usize,
    pub include_assistant: bool,
    pub prev_instructions_fp: Option<String>,
    pub control_plane: String,
    pub control_plane_fp: Option<String>,
    pub prev_control_plane_fp: Option<String>,
    pub runtime_hint: bool,
    pub plane_workspace_dir: Option<String>,
    pub session_reloaded: bool,
    pub deferred_notices: Vec<String>,
    pub context_block_available: bool,
    pub compaction_budget: Option<usize>,
    pub use_compaction_budget: bool,
}

impl Default for TurnBuildOptions {
    fn default() -> Self {
        Self {
            first: true,
            start: 0,
            include_assistant: true,
            prev_instructions_fp: None,
            control_plane: String::new(),
            control_plane_fp: None,
            prev_control_plane_fp: None,
            runtime_hint: false,
            plane_workspace_dir: None,
            session_reloaded: false,
            deferred_notices: Vec::new(),
            context_block_available: true,
            compaction_budget: None,
            use_compaction_budget: false,
        }
    }
}

#[derive(Debug, Clone)]
struct LineEntry {
    kind: String,
    scope: Option<String>,
    text: String,
    raw_text: String,
    action: String,
    raw_result: String,
    restored_label: String,
    img_idx: Option<usize>,
    pure_reminder: bool,
    is_live_request: bool,
    compact_text: Option<String>,
    has_preview: bool,
}

impl LineEntry {
    fn simple(kind: &str, scope: Option<String>, text: String) -> Self {
        Self {
            kind: kind.to_string(),
            scope,
            text,
            raw_text: String::new(),
            action: String::new(),
            raw_result: String::new(),
            restored_label: String::new(),
            img_idx: None,
            pure_reminder: false,
            is_live_request: false,
            compact_text: None,
            has_preview: false,
        }
    }
}

fn summarize_fold_actions(items: &[LineEntry], max_bytes: usize) -> String {
    let mut order: Vec<String> = Vec::new();
    let mut counts: HashMap<String, usize> = HashMap::new();
    for item in items {
        let act = sanitize_single_line(if item.action.is_empty() {
            "Tool result"
        } else {
            &item.action
        });
        if act.is_empty() {
            continue;
        }
        if !counts.contains_key(&act) {
            order.push(act.clone());
        }
        *counts.entry(act).or_insert(0) += 1;
    }
    if order.is_empty() {
        return String::new();
    }
    let mut parts: Vec<String> = Vec::new();
    let mut used = 0usize;
    for (i, act) in order.iter().enumerate() {
        let n = counts[act];
        let suffix = if n > 1 {
            format!(" (×{n})")
        } else {
            String::new()
        };
        let remaining = order.len() - i - 1;
        let more_note = if remaining > 0 {
            format!("; +{remaining} more")
        } else {
            String::new()
        };
        let sep_len = if parts.is_empty() { 0 } else { 2 };
        let item_budget = 16.max(
            64.min(
                max_bytes
                    .saturating_sub(used)
                    .saturating_sub(suffix.len())
                    .saturating_sub(sep_len),
            ),
        );
        let clipped = utf8_head_bytes(act, item_budget);
        let entry = if clipped.len() < act.len() && item_budget >= 20 {
            format!("{}…{suffix}", utf8_head_bytes(act, item_budget - 3))
        } else {
            format!("{clipped}{suffix}")
        };
        let next_bytes = used + sep_len + entry.len();
        if next_bytes + more_note.len() > max_bytes {
            if parts.is_empty() {
                return utf8_head_bytes(&entry, max_bytes).to_string();
            }
            return format!("{}; +{} more", parts.join("; "), order.len() - i);
        }
        parts.push(entry);
        used = next_bytes;
    }
    parts.join("; ")
}

pub async fn build_turn(
    body: &Value,
    opts: &TurnBuildOptions,
    budgets: &MediaBudgets,
) -> BuiltTurn {
    let messages = body
        .get("messages")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let all_body = body_messages(messages);
    let delta: Vec<Value> = all_body.into_iter().skip(opts.start).collect();
    let mut stats = TurnBuildStats {
        sent: delta.len(),
        ..Default::default()
    };
    let mut candidates: Vec<CandidateImage> = Vec::new();
    let mut entries: Vec<LineEntry> = Vec::new();
    let mut user_idx: Vec<usize> = Vec::new();
    let mut calls: HashMap<String, (String, bool, usize, Option<String>)> = HashMap::new();
    let mut has_compaction = false;

    let instructions = messages
        .iter()
        .filter(|m| {
            let r = m.get("role").and_then(Value::as_str).unwrap_or("");
            r == "system" || r == "developer"
        })
        .map(|m| text_of_content(m.get("content").unwrap_or(&Value::Null)))
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("\n\n");
    let instructions_fp = text_fp(&instructions);

    if !opts.deferred_notices.is_empty() {
        entries.push(LineEntry::simple(
            "note",
            None,
            opts.deferred_notices.join("\n"),
        ));
    }

    for raw in &delta {
        let role = raw.get("role").and_then(Value::as_str).unwrap_or("");
        let msg = if role == "user" {
            body_message(raw)
        } else {
            raw.clone()
        };
        if role == "assistant" {
            if !opts.include_assistant {
                continue;
            }
            let t = text_of_content(msg.get("content").unwrap_or(&Value::Null));
            let scope = has_compaction.then(|| "after-compaction".to_string());
            if !t.is_empty() {
                let mut e = LineEntry::simple("assistant", scope.clone(), format!("You: {t}"));
                e.raw_text = t;
                entries.push(e);
            }
            if let Some(tcs) = msg.get("tool_calls").and_then(Value::as_array) {
                for call in tcs {
                    let Some(name) = call
                        .get("function")
                        .and_then(|f| f.get("name"))
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                    else {
                        continue;
                    };
                    let args_raw = call
                        .get("function")
                        .and_then(|f| f.get("arguments"))
                        .and_then(Value::as_str)
                        .unwrap_or("{}");
                    let args_val = serde_json::from_str::<Value>(args_raw).unwrap_or(json!({}));
                    let action = describe_action(name, &args_val);
                    let mut e = LineEntry::simple(
                        "tool",
                        scope.clone(),
                        format!("{action} (no result recorded)"),
                    );
                    e.action = action.clone();
                    let at = entries.len();
                    entries.push(e);
                    if let Some(cid) = call.get("id").and_then(Value::as_str) {
                        calls.insert(cid.to_string(), (action, false, at, scope.clone()));
                    }
                }
            }
            continue;
        }
        if role == "tool" {
            let content = msg.get("content").unwrap_or(&Value::Null);
            let (marks, notes) = take_media(content, &mut candidates, budgets).await;
            let raw_text = text_of_content(content);
            let (clean_text, tool_notices) = extract_trailing_tool_task_notifications(&raw_text);
            let text = if tool_notices.is_empty() {
                clean_text
            } else {
                let ptr_lines: Vec<String> = if opts.context_block_available {
                    tool_notices
                        .iter()
                        .map(|b| format!("[task-notification block={}]", b.block_id))
                        .collect()
                } else {
                    vec!["[omitted background task notification]".to_string(); tool_notices.len()]
                };
                let ptr_suffix = ptr_lines.join("\n");
                if clean_text.is_empty() {
                    ptr_suffix
                } else {
                    format!("{clean_text}\n{ptr_suffix}")
                }
            };
            let scope = has_compaction.then(|| "after-compaction".to_string());
            let tcid = msg
                .get("tool_call_id")
                .and_then(Value::as_str)
                .unwrap_or("");
            if let Some((action, used, at, known_scope)) = calls.get_mut(tcid)
                && !*used
            {
                *used = true;
                let merged_scope = known_scope.clone().or_else(|| scope.clone());
                let rendered = if text.is_empty() {
                    format!("{action} → (no text result)")
                } else {
                    format!("{action} → result:\n{text}")
                };
                let mut e = LineEntry::simple("tool", merged_scope, rendered);
                e.action = action.clone();
                e.raw_result = text;
                entries[*at] = e;
            } else {
                let shown = if text.is_empty() {
                    "(no text result)"
                } else {
                    &text
                };
                let mut e =
                    LineEntry::simple("tool", scope.clone(), format!("Tool result: {shown}"));
                e.action = "Tool result".to_string();
                e.raw_result = text;
                entries.push(e);
            }
            for idx in marks {
                let mut img_e = LineEntry::simple("img", scope.clone(), String::new());
                img_e.img_idx = Some(idx);
                entries.push(img_e);
            }
            for note in notes {
                entries.push(LineEntry::simple("note", scope.clone(), note));
            }
            continue;
        }
        if role != "user" {
            continue;
        }
        let content = msg.get("content").unwrap_or(&Value::Null);
        let (marks, notes) = take_media(content, &mut candidates, budgets).await;
        let text = text_of_content(content);
        let compacted = if opts.include_assistant
            && opts.start == 0
            && !has_compaction
            && user_idx.is_empty()
        {
            split_compaction_message(&text)
        } else {
            None
        };
        if let Some(comp) = compacted {
            has_compaction = true;
            user_idx.push(entries.len());
            let mut sum_e = LineEntry::simple(
                "compaction-summary",
                Some("before-compaction".to_string()),
                format!(
                    "User (compaction summary of earlier history): {}",
                    comp.summary_raw
                ),
            );
            sum_e.raw_text = comp.summary_raw;
            entries.push(sum_e);
            if !comp.restored_raw.is_empty() {
                let mut rest_e = LineEntry::simple(
                    "restored",
                    Some("before-compaction".to_string()),
                    format!("[{}]\n{}", comp.restored_label, comp.restored_raw),
                );
                rest_e.raw_text = comp.restored_raw;
                rest_e.restored_label = comp.restored_label;
                entries.push(rest_e);
            }
            for idx in marks {
                let mut img_e =
                    LineEntry::simple("img", Some("before-compaction".to_string()), String::new());
                img_e.img_idx = Some(idx);
                entries.push(img_e);
            }
            for note in notes {
                entries.push(LineEntry::simple(
                    "note",
                    Some("before-compaction".to_string()),
                    note,
                ));
            }
            continue;
        }

        let scope = has_compaction.then(|| "after-compaction".to_string());
        let has_media = !marks.is_empty() || !notes.is_empty();
        user_idx.push(entries.len());
        let mut user_e = LineEntry::simple(
            "user",
            scope.clone(),
            if opts.include_assistant {
                format!("User: {text}")
            } else {
                text.clone()
            },
        );
        user_e.raw_text = text.clone();
        user_e.pure_reminder = !has_media && is_pure_system_reminder_text(&text);
        entries.push(user_e);
        for idx in marks {
            let mut img_e = LineEntry::simple("img", scope.clone(), String::new());
            img_e.img_idx = Some(idx);
            entries.push(img_e);
        }
        for note in notes {
            entries.push(LineEntry::simple("note", scope.clone(), note));
        }
    }

    let mut chosen = HashSet::new();
    let mut left_images = budgets.max_latest_images;
    let mut left_bytes = budgets.max_turn_media_bytes;
    for (idx, c) in candidates.iter().enumerate().rev() {
        if left_images > 0 && c.bytes <= left_bytes {
            chosen.insert(idx);
            left_images -= 1;
            left_bytes -= c.bytes;
        }
    }

    let user_set: HashSet<usize> = user_idx.into_iter().collect();
    let mut line_items: Vec<LineEntry> = Vec::new();
    let mut line_user_idx: Vec<usize> = Vec::new();
    for (i, e) in entries.into_iter().enumerate() {
        if e.kind != "img" {
            if user_set.contains(&i) {
                line_user_idx.push(line_items.len());
            }
            line_items.push(e);
            continue;
        }
        if let Some(c_idx) = e.img_idx
            && !chosen.contains(&c_idx)
        {
            if user_set.contains(&i) {
                line_user_idx.push(line_items.len());
            }
            line_items.push(LineEntry::simple(
                "note",
                e.scope,
                "(an image in this message could not be passed)".to_string(),
            ));
        }
    }

    let mut image_blocks = Vec::new();
    for (idx, c) in candidates.into_iter().enumerate() {
        if chosen.contains(&idx) {
            image_blocks.push(PromptBlock::Image {
                mime_type: c.mime_type,
                data: c.data,
            });
        }
    }
    stats.images = image_blocks.len();

    if !line_user_idx.is_empty() {
        let mut live_pos = *line_user_idx.last().unwrap();
        for &u_pos in line_user_idx.iter().rev() {
            if !line_items[u_pos].pure_reminder {
                live_pos = u_pos;
                break;
            }
        }
        line_items[live_pos].is_live_request = true;
    }

    if has_compaction {
        let mut after_pre_idx = 0usize;
        while after_pre_idx < line_items.len()
            && line_items[after_pre_idx].scope.as_deref() == Some("before-compaction")
        {
            after_pre_idx += 1;
        }
        let live_at = line_items.iter().position(|x| x.is_live_request);
        let has_post_compaction_history = match live_at {
            Some(la) => {
                (la > after_pre_idx && after_pre_idx > 0)
                    || (la < after_pre_idx && after_pre_idx < line_items.len())
            }
            None => false,
        };
        if has_post_compaction_history {
            line_items.insert(
                after_pre_idx,
                LineEntry::simple("boundary", None, COMPACTION_BOUNDARY_LINE.to_string()),
            );
            for u in &mut line_user_idx {
                if *u >= after_pre_idx {
                    *u += 1;
                }
            }
        }
    }

    let live_at_for_sep = line_items.iter().position(|x| x.is_live_request);
    if let Some(la) = live_at_for_sep
        && la > 0
        && (opts.include_assistant || line_user_idx.len() >= 2)
    {
        for &u_pos in &line_user_idx {
            if line_items[u_pos].kind != "compaction-summary"
                && !line_items[u_pos].text.starts_with("User: ")
            {
                line_items[u_pos].text = format!("User: {}", line_items[u_pos].text);
            }
        }
        line_items.splice(
            la..la,
            [
                LineEntry::simple("sep", None, "---".to_string()),
                LineEntry::simple("sep", None, String::new()),
                LineEntry::simple("sep", None, "Current request:".to_string()),
            ],
        );
    }

    let cp_text = opts.control_plane.as_str();
    let cp_fp = opts
        .control_plane_fp
        .clone()
        .unwrap_or_else(|| text_fp(cp_text));
    let mut head: Vec<String> = Vec::new();
    if !instructions.is_empty()
        && (opts.first
            || opts
                .prev_instructions_fp
                .as_deref()
                .is_some_and(|prev| prev != instructions_fp))
    {
        head.push(if opts.first {
            format!("Instructions:\n{instructions}")
        } else {
            format!("The user's instructions have been updated:\n{instructions}")
        });
    }
    if !cp_text.is_empty()
        && (opts.first
            || opts
                .prev_control_plane_fp
                .as_deref()
                .is_some_and(|prev| prev != cp_fp))
    {
        head.push(if opts.first {
            format!("Harness control plane:\n{cp_text}")
        } else {
            format!("The harness's tools have changed:\n{cp_text}")
        });
    }
    let plane_ws_dir = opts
        .plane_workspace_dir
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let ws_dir = plane_ws_dir.map(ToOwned::to_owned).or_else(|| {
        opts.runtime_hint
            .then(|| extract_workspace_dir(&runtime_of(messages).environment))
            .flatten()
    });
    let ws_notice = ws_dir.map(|dir| {
        format!(
            "Downstream harness working directory: {dir} (resolve all project file paths under this directory, not the upstream runtime's empty scratch workspace)."
        )
    });
    if opts.runtime_hint {
        let base_notice = "Runtime context (date, environment, project rules, recalled memory) is not inlined. Call local_mcp.get_runtime_context with {\"section\":\"environment\"} to read the currently effective project rules before acting; {\"section\":\"memory\"} returns recalled memory and {\"section\":\"all\"} (default) returns everything.";
        match ws_notice {
            Some(line) => head.push(format!("{line}\n{base_notice}")),
            None => head.push(base_notice.to_string()),
        }
    } else if let Some(line) = ws_notice {
        head.push(line);
    }
    if opts.session_reloaded {
        head.push(
            "Session reloaded: the local MCP server name suffix may have changed after reload. Always use the current local_mcp_* server name listed under <mcp_servers>, and never reuse an older local_mcp_* server name from earlier tool calls.".to_string(),
        );
    }
    let show_continue = opts.include_assistant
        && match live_at_for_sep {
            Some(la) => la > 0 || (la == 0 && has_compaction && line_items.len() > 1),
            None => line_items.len() > 1,
        };
    if show_continue {
        head.push(
            "Continue the conversation below. Everything before the separator line is history; the final section is the user's current request.".to_string(),
        );
    }
    if has_compaction && opts.include_assistant {
        if opts.context_block_available {
            head.push(
                "History layout: items above the compaction boundary (scope=before-compaction) are earlier history already summarized before the last compaction plus optional pre-compaction file caches; items between the compaction boundary and 'Current request:' (scope=after-compaction) are the verbatim tail from the previous context window and recent turns. Treat post-boundary turns as the authoritative latest state. Do not fetch before-compaction file caches (compaction-restored-files), volatile reminders, or older context-blocks via local_mcp.get_context_block unless the current request specifically needs an exact omitted detail (if a compaction-summary pointer is truncated, you may fetch it when earlier decisions or context are needed).".to_string(),
            );
        } else {
            head.push(
                "History layout: items above the compaction boundary are earlier history already summarized before the last compaction; items below it are the verbatim tail from the previous context window and recent turns.".to_string(),
            );
        }
    }
    let mut head_text = head.join("\n\n");

    let assemble = |ht: &str, items: &[LineEntry]| -> String {
        let body_text = items
            .iter()
            .map(|x| x.text.as_str())
            .collect::<Vec<_>>()
            .join("\n\n");
        if ht.is_empty() {
            body_text
        } else if body_text.is_empty() {
            ht.to_string()
        } else {
            format!("{ht}\n\n{body_text}")
        }
    };

    struct BlockCollector {
        extracted_order: Vec<String>,
        extracted_map: HashMap<String, ExtractedBlock>,
        dropped_blocks: Vec<DroppedBlockMeta>,
        context_block_available: bool,
    }

    impl BlockCollector {
        fn add(
            &mut self,
            raw: &str,
            kind: &str,
            scope: Option<&str>,
            label: Option<&str>,
        ) -> (String, usize) {
            let raw_bytes = raw.len();
            let block_id = format!("cb-{}", &digest16(raw)[..12]);
            if self.context_block_available && !self.extracted_map.contains_key(&block_id) {
                self.extracted_order.push(block_id.clone());
                self.extracted_map.insert(
                    block_id.clone(),
                    ExtractedBlock {
                        block_id: block_id.clone(),
                        kind: kind.to_string(),
                        scope: scope.map(ToOwned::to_owned),
                        label: label.map(|l| preview_line(l, 120)),
                        bytes: raw_bytes,
                        raw: raw.to_string(),
                    },
                );
            }
            self.dropped_blocks.push(DroppedBlockMeta {
                block_id: block_id.clone(),
                kind: kind.to_string(),
                scope: scope.map(ToOwned::to_owned),
                bytes: raw_bytes,
            });
            (block_id, raw_bytes)
        }
    }

    let initial_extracted = extract_context_blocks(messages);
    let extracted_order: Vec<String> = initial_extracted
        .iter()
        .map(|b| b.block_id.clone())
        .collect();
    let extracted_map: HashMap<String, ExtractedBlock> = initial_extracted
        .into_iter()
        .map(|b| (b.block_id.clone(), b))
        .collect();
    let mut collector = BlockCollector {
        extracted_order,
        extracted_map,
        dropped_blocks: Vec::new(),
        context_block_available: opts.context_block_available,
    };
    let mut prompt_oversize = false;
    let mut text = assemble(&head_text, &line_items);

    let format_ptr =
        |block_id: &str, kind: &str, scope: Option<&str>, raw_bytes: usize, note: Option<&str>| {
            if !opts.context_block_available {
                let sc = scope.map(|s| format!(" ({s})")).unwrap_or_default();
                format!("[omitted {kind}{sc}, {raw_bytes} bytes]")
            } else {
                let sc = scope.map(|s| format!(" scope={s}")).unwrap_or_default();
                let nt = note.map(|n| format!(" — {n}")).unwrap_or_default();
                format!("[context-block id={block_id} kind={kind}{sc} bytes={raw_bytes}{nt}]")
            }
        };

    let mut restored_spilled = false;
    for item in &mut line_items {
        if item.kind != "restored" || item.is_live_request {
            continue;
        }
        let raw = if item.raw_text.is_empty() {
            item.text.clone()
        } else {
            item.raw_text.clone()
        };
        let label = if item.restored_label.is_empty() {
            "Pre-compaction restored context".to_string()
        } else {
            item.restored_label.clone()
        };
        let (block_id, raw_bytes) = collector.add(
            &raw,
            "compaction-restored-files",
            Some("before-compaction"),
            Some(&label),
        );
        item.text = if opts.context_block_available {
            let ptr = format_ptr(
                &block_id,
                "compaction-restored-files",
                Some("before-compaction"),
                raw_bytes,
                Some("stale pre-compaction cache; prefer Read on current files"),
            );
            format!("{label} → {ptr}")
        } else {
            format!("{label} → [omitted, {raw_bytes} bytes]")
        };
        restored_spilled = true;
    }
    if restored_spilled {
        text = assemble(&head_text, &line_items);
    }

    let use_compaction_budget = opts.use_compaction_budget || opts.compaction_budget.is_some();
    let raw_max_bytes = opts
        .compaction_budget
        .filter(|&b| b > 0)
        .map(|b| b.min(PROMPT_SAFE_MAX_BYTES))
        .unwrap_or(PROMPT_SAFE_MAX_BYTES);
    let initial_slash_reserve = if LEADING_SLASH_RE.is_match(&text) && raw_max_bytes >= 4 {
        3
    } else {
        0
    };
    let max_bytes = raw_max_bytes - initial_slash_reserve;

    let is_compaction_indexed = use_compaction_budget && opts.context_block_available;
    let has_task_notice_block = collector
        .extracted_map
        .values()
        .any(|b| b.kind == "task-notice");
    let base_head_text = head_text.clone();
    let mut guidance_injected = false;
    let was_under_budget_before_guidance = text.len() <= max_bytes;

    if is_compaction_indexed {
        let g_len = COMPACTION_CONTEXT_BLOCK_GUIDANCE.len();
        if (!collector.dropped_blocks.is_empty()
            || has_task_notice_block
            || !was_under_budget_before_guidance)
            && max_bytes >= g_len + 128
        {
            head_text = if head_text.is_empty() {
                COMPACTION_CONTEXT_BLOCK_GUIDANCE.to_string()
            } else {
                format!("{head_text}\n\n{COMPACTION_CONTEXT_BLOCK_GUIDANCE}")
            };
            guidance_injected = true;
            text = assemble(&head_text, &line_items);
        }
    }

    if text.len() > max_bytes {
        if !has_compaction
            && opts.include_assistant
            && opts.context_block_available
            && !is_compaction_indexed
        {
            let spill_hint = "Some older history items below are externalized as [context-block id=...] pointers while the most recent turns stay inline. Only call local_mcp.get_context_block when the current request specifically needs an exact omitted detail.";
            head_text = if head_text.is_empty() {
                spill_hint.to_string()
            } else {
                format!("{head_text}\n\n{spill_hint}")
            };
            text = assemble(&head_text, &line_items);
        }

        let spill_tool_item = |item: &mut LineEntry,
                               action_limit: usize,
                               only_if_smaller: bool,
                               include_preview: bool,
                               col: &mut BlockCollector|
         -> bool {
            let raw = if !item.raw_result.is_empty() && item.raw_result.len() >= item.action.len() {
                item.raw_result.clone()
            } else {
                item.text.clone()
            };
            let act_src = if item.action.is_empty() {
                "Tool result"
            } else {
                &item.action
            };
            let safe_action = if is_compaction_indexed {
                utf8_head_bytes(&sanitize_single_line(act_src), action_limit).to_string()
            } else {
                preview_line(act_src, action_limit)
            };
            let scope_str = item.scope.clone().unwrap_or_else(|| {
                if has_compaction {
                    "after-compaction".to_string()
                } else {
                    "earlier-history".to_string()
                }
            });
            let raw_bytes = raw.len();
            let block_id = format!("cb-{}", &digest16(&raw)[..12]);
            let ptr = format_ptr(
                &block_id,
                "history-spill",
                Some(&scope_str),
                raw_bytes,
                None,
            );
            let compact_text = format!("{safe_action} → {ptr}");
            let mut next_text = compact_text.clone();
            let mut has_preview = false;
            if include_preview && is_compaction_indexed && !item.raw_result.is_empty() {
                let preview = head_tail_preview_line(&item.raw_result, 120);
                if !preview.is_empty() {
                    let with_preview = format!("{safe_action} | preview: {preview} → {ptr}");
                    if !only_if_smaller || with_preview.len() < item.text.len() {
                        next_text = with_preview;
                        has_preview = true;
                    } else {
                        return false;
                    }
                }
            }
            if only_if_smaller && next_text.len() >= item.text.len() {
                return false;
            }
            col.add(&raw, "history-spill", Some(&scope_str), Some(&safe_action));
            item.text = next_text;
            if is_compaction_indexed {
                item.compact_text = Some(compact_text);
                item.has_preview = has_preview;
            }
            true
        };

        let mut total_bytes: usize;
        let mut needs_assemble = false;

        if use_compaction_budget {
            let mut tool_entries: Vec<(usize, usize)> = line_items
                .iter()
                .enumerate()
                .filter(|(_, it)| it.kind == "tool" && !it.is_live_request)
                .map(|(i, it)| (i, it.text.len()))
                .collect();
            tool_entries.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            let mut tools_spilled = false;
            for (idx, _) in tool_entries {
                if spill_tool_item(
                    &mut line_items[idx],
                    80,
                    true,
                    is_compaction_indexed,
                    &mut collector,
                ) {
                    tools_spilled = true;
                }
            }
            if tools_spilled {
                text = assemble(&head_text, &line_items);
            }

            let build_tools_fold_note = |fold_items: &[LineEntry],
                                         scope: &str,
                                         col: &mut BlockCollector|
             -> Option<LineEntry> {
                let seg_raw = fold_items
                    .iter()
                    .map(|x| x.text.as_str())
                    .collect::<Vec<_>>()
                    .join("\n\n");
                let raw_bytes = seg_raw.len();
                let block_id = format!("cb-{}", &digest16(&seg_raw)[..12]);
                let ptr = format_ptr(&block_id, "history-fold", Some(scope), raw_bytes, None);
                let compact_summary = format!("Tools omitted ({} items) → {ptr}", fold_items.len());
                if compact_summary.len() >= raw_bytes {
                    return None;
                }
                let mut summary_text = compact_summary.clone();
                let mut label = format!("Tools omitted ({} items)", fold_items.len());
                if is_compaction_indexed {
                    let act_sum = summarize_fold_actions(fold_items, 160);
                    if !act_sum.is_empty() {
                        let with_actions = format!(
                            "Tools omitted ({} items; {act_sum}) → {ptr}",
                            fold_items.len()
                        );
                        if with_actions.len() < raw_bytes {
                            summary_text = with_actions;
                        }
                        label = format!("Tools omitted ({} items; {act_sum})", fold_items.len());
                    }
                }
                col.add(&seg_raw, "history-fold", Some(scope), Some(&label));
                let mut note =
                    LineEntry::simple("note", Some(scope.to_string()), summary_text.clone());
                if is_compaction_indexed && summary_text != compact_summary {
                    note.compact_text = Some(compact_summary);
                }
                Some(note)
            };

            if text.len() > max_bytes {
                let mut i = 0usize;
                while i < line_items.len() && text.len() > max_bytes {
                    if line_items[i].kind != "tool" || line_items[i].is_live_request {
                        i += 1;
                        continue;
                    }
                    let seg_scope = line_items[i].scope.clone().unwrap_or_else(|| {
                        if has_compaction {
                            "after-compaction".to_string()
                        } else {
                            "earlier-history".to_string()
                        }
                    });
                    let mut j = i + 1;
                    while j < line_items.len() {
                        if line_items[j].kind != "tool" || line_items[j].is_live_request {
                            break;
                        }
                        let next_sc = line_items[j].scope.clone().unwrap_or_else(|| {
                            if has_compaction {
                                "after-compaction".to_string()
                            } else {
                                "earlier-history".to_string()
                            }
                        });
                        if next_sc != seg_scope {
                            break;
                        }
                        j += 1;
                    }
                    if j - i >= 2
                        && let Some(note) =
                            build_tools_fold_note(&line_items[i..j], &seg_scope, &mut collector)
                    {
                        line_items.splice(i..j, [note]);
                        text = assemble(&head_text, &line_items);
                        i += 1;
                        continue;
                    }
                    i = j;
                }
            }

            if is_compaction_indexed && text.len() > max_bytes {
                let mut preview_cands: Vec<(usize, usize)> = line_items
                    .iter()
                    .enumerate()
                    .filter_map(|(i, it)| {
                        if it.kind == "tool" && !it.is_live_request && it.has_preview {
                            let ct = it.compact_text.as_ref()?;
                            let saved = it.text.len().saturating_sub(ct.len());
                            (saved > 0).then_some((i, saved))
                        } else {
                            None
                        }
                    })
                    .collect();
                preview_cands.sort_by_key(|a| std::cmp::Reverse(a.1));
                for (idx, _) in preview_cands {
                    if text.len() <= max_bytes {
                        break;
                    }
                    if let Some(ct) = line_items[idx].compact_text.clone() {
                        line_items[idx].text = ct;
                        line_items[idx].has_preview = false;
                        text = assemble(&head_text, &line_items);
                    }
                }
            }

            if is_compaction_indexed && guidance_injected {
                let has_addressable = !collector.dropped_blocks.is_empty() || has_task_notice_block;
                let should_drop = !has_addressable
                    || (text.len() > max_bytes
                        && (was_under_budget_before_guidance
                            || (opts.compaction_budget.is_some() && max_bytes < 4096)));
                if should_drop {
                    head_text = base_head_text;
                    text = assemble(&head_text, &line_items);
                }
            }
            total_bytes = text.len();
        } else {
            total_bytes = text.len();
            for item in &mut line_items {
                if total_bytes <= max_bytes {
                    break;
                }
                if item.kind != "tool" || item.is_live_request || item.text.len() <= 256 {
                    continue;
                }
                let old_len = item.text.len();
                spill_tool_item(item, 160, false, false, &mut collector);
                total_bytes = total_bytes + item.text.len() - old_len;
                needs_assemble = true;
            }
        }

        for item in &mut line_items {
            if total_bytes <= max_bytes {
                break;
            }
            if item.is_live_request
                || matches!(item.kind.as_str(), "sep" | "boundary" | "restored" | "tool")
                || item.text.len() <= 256
            {
                continue;
            }
            let old_len = item.text.len();
            if item.kind == "compaction-summary" {
                let raw = if item.raw_text.is_empty() {
                    item.text.clone()
                } else {
                    item.raw_text.clone()
                };
                let preview = compaction_summary_preview(&raw, 160);
                let (block_id, raw_bytes) = collector.add(
                    &raw,
                    "compaction-summary",
                    Some("before-compaction"),
                    Some(&format!("Compaction summary: {preview}")),
                );
                let ptr = format_ptr(
                    &block_id,
                    "compaction-summary",
                    Some("before-compaction"),
                    raw_bytes,
                    Some(
                        "truncated compaction summary; call local_mcp.get_context_block if earlier context is needed",
                    ),
                );
                let inline_prefix = "User (compaction summary of earlier history):\n";
                let base_text = format!("{inline_prefix}{ptr}");
                let projected_without = total_bytes - old_len + base_text.len() + 1;
                if max_bytes > projected_without && max_bytes - projected_without >= 512 {
                    let avail = max_bytes - projected_without;
                    item.text = format!("{inline_prefix}{}\n{ptr}", utf8_head_tail(&raw, avail));
                } else {
                    item.text =
                        format!("User (compaction summary of earlier history): {preview} {ptr}");
                }
            } else {
                let raw = if item.raw_text.is_empty() {
                    item.text.clone()
                } else {
                    item.raw_text.clone()
                };
                let head40 = preview_line(&raw, 40);
                let prefix = if item.kind == "assistant" {
                    "You: "
                } else if item.text.starts_with("User: ") {
                    "User: "
                } else {
                    ""
                };
                let scope_str = item.scope.clone().unwrap_or_else(|| {
                    if has_compaction {
                        "after-compaction".to_string()
                    } else {
                        "earlier-history".to_string()
                    }
                });
                let (block_id, raw_bytes) = collector.add(
                    &raw,
                    "history-spill",
                    Some(&scope_str),
                    Some(&format!("{prefix}{head40}")),
                );
                let ptr = format_ptr(
                    &block_id,
                    "history-spill",
                    Some(&scope_str),
                    raw_bytes,
                    None,
                );
                item.text = format!("{prefix}{head40} {ptr}");
            }
            total_bytes = total_bytes + item.text.len() - old_len;
            needs_assemble = true;
        }
        if needs_assemble {
            text = assemble(&head_text, &line_items);
        }

        const OVERSIZE_LIVE_MIN_BUDGET: usize = 8192;
        let mut live_idx = line_items.iter().position(|x| x.is_live_request);
        let live_target_reserve = |idx: Option<usize>, items: &[LineEntry]| -> usize {
            let Some(i) = idx else { return 0 };
            let len = items[i].text.len();
            if len <= max_bytes {
                len
            } else {
                OVERSIZE_LIVE_MIN_BUDGET.min(max_bytes / 2)
            }
        };
        let overhead_without_live =
            |idx: Option<usize>, ht: &str, items: &mut [LineEntry]| -> usize {
                let Some(i) = idx else {
                    return assemble(ht, items).len();
                };
                let saved = std::mem::replace(&mut items[i].text, "x".to_string());
                let bytes = assemble(ht, items).len().saturating_sub(1);
                items[i].text = saved;
                bytes
            };
        let need_non_live_shrink =
            |cur_text: &str, idx: Option<usize>, ht: &str, items: &mut [LineEntry]| -> bool {
                cur_text.len() > max_bytes
                    && overhead_without_live(idx, ht, items) + live_target_reserve(idx, items)
                        > max_bytes
            };

        let fold_range = |fold_start: usize,
                          fold_end: usize,
                          scope: &str,
                          heading: &str,
                          label_prefix: &str,
                          ht: &str,
                          items: &mut Vec<LineEntry>,
                          cur_live: &mut Option<usize>,
                          cur_text: &mut String,
                          col: &mut BlockCollector| {
            let total = fold_end.saturating_sub(fold_start);
            if total == 0 {
                return;
            }
            let base_overhead = overhead_without_live(*cur_live, ht, items);
            let reserve = live_target_reserve(*cur_live, items);
            let mut fold_count = 0usize;
            let mut folded_bytes = 0usize;
            while fold_count < total {
                folded_bytes +=
                    items[fold_start + fold_count].text.len() + if fold_count > 0 { 2 } else { 0 };
                fold_count += 1;
                if base_overhead.saturating_sub(folded_bytes) + 180 + reserve <= max_bytes {
                    break;
                }
            }
            let folded_raw = items[fold_start..fold_start + fold_count]
                .iter()
                .map(|x| x.text.as_str())
                .collect::<Vec<_>>()
                .join("\n\n");
            let (block_id, raw_bytes) = col.add(
                &folded_raw,
                "history-fold",
                Some(scope),
                Some(&format!("{label_prefix} ({fold_count} items)")),
            );
            let ptr = format_ptr(&block_id, "history-fold", Some(scope), raw_bytes, None);
            items.splice(
                fold_start..fold_start + fold_count,
                [LineEntry::simple(
                    "note",
                    Some(scope.to_string()),
                    format!("{heading} ({fold_count} items) → {ptr}"),
                )],
            );
            *cur_live = items.iter().position(|x| x.is_live_request);
            *cur_text = assemble(ht, items);
        };

        if need_non_live_shrink(&text, live_idx, &head_text, &mut line_items) {
            let hist_end = match live_idx {
                Some(li) if li >= 3 && line_items[li - 1].kind == "sep" => li - 3,
                Some(li) => li,
                None => line_items.len(),
            };
            if hist_end > 0 {
                let boundary_idx = if has_compaction {
                    line_items[..hist_end]
                        .iter()
                        .position(|x| x.kind == "boundary")
                } else {
                    None
                };
                if let Some(bi) = boundary_idx
                    && bi + 1 < hist_end
                {
                    fold_range(
                        bi + 1,
                        hist_end,
                        "after-compaction",
                        "Earlier turns in current window folded",
                        "Earlier turns in current window",
                        &head_text,
                        &mut line_items,
                        &mut live_idx,
                        &mut text,
                        &mut collector,
                    );
                }
                if need_non_live_shrink(&text, live_idx, &head_text, &mut line_items) {
                    let fallback_end = match live_idx {
                        Some(li) if li >= 3 && line_items[li - 1].kind == "sep" => li - 3,
                        Some(li) => li,
                        None => line_items.len(),
                    };
                    fold_range(
                        0,
                        fallback_end,
                        if has_compaction {
                            "before-compaction"
                        } else {
                            "earlier-history"
                        },
                        "Earlier history externalized",
                        "Earlier history",
                        &head_text,
                        &mut line_items,
                        &mut live_idx,
                        &mut text,
                        &mut collector,
                    );
                }
            }
        }

        if !head_text.is_empty()
            && need_non_live_shrink(&text, live_idx, &head_text, &mut line_items)
        {
            let raw_head = head_text.clone();
            let (block_id, raw_bytes) = collector.add(
                &raw_head,
                "prompt-head",
                Some("system"),
                Some("System instructions and harness control plane header"),
            );
            let head_suffix = format!(
                "\n{}",
                format_ptr(
                    &block_id,
                    "prompt-head",
                    Some("system"),
                    raw_bytes,
                    Some("system instructions/tools header, not conversation history"),
                )
            );
            let min_overhead = overhead_without_live(live_idx, &head_suffix, &mut line_items);
            let head_budget = max_bytes
                .saturating_sub(min_overhead)
                .saturating_sub(live_target_reserve(live_idx, &line_items));
            head_text = format!("{}{head_suffix}", utf8_head_bytes(&raw_head, head_budget));
            text = assemble(&head_text, &line_items);
        }

        if text.len() > max_bytes
            && let Some(li) = live_idx
        {
            let raw = if line_items[li].raw_text.is_empty() {
                line_items[li].text.clone()
            } else {
                line_items[li].raw_text.clone()
            };
            let is_summary_live = line_items[li].kind == "compaction-summary";
            let live_kind = if is_summary_live {
                "compaction-summary"
            } else {
                "history-spill"
            };
            let live_scope = if is_summary_live {
                "before-compaction".to_string()
            } else {
                line_items[li].scope.clone().unwrap_or_else(|| {
                    if has_compaction {
                        "after-compaction".to_string()
                    } else {
                        "current-request".to_string()
                    }
                })
            };
            let lbl = if is_summary_live {
                format!(
                    "Compaction summary: {}",
                    compaction_summary_preview(&raw, 100)
                )
            } else {
                format!("Live user message: {}", preview_line(&raw, 80))
            };
            let (block_id, raw_bytes) =
                collector.add(&raw, live_kind, Some(&live_scope), Some(&lbl));
            prompt_oversize = true;
            let prefix = if is_summary_live {
                "User (compaction summary of earlier history): "
            } else if line_items[li].text.starts_with("User: ") {
                "User: "
            } else {
                ""
            };
            let suffix = if opts.context_block_available {
                format!(
                    "\n[context-block id={block_id} kind={live_kind} scope={live_scope} bytes={raw_bytes} warning=prompt_oversize]"
                )
            } else {
                format!(
                    "\n[omitted {live_kind} ({live_scope}), {raw_bytes} bytes, warning=prompt_oversize]"
                )
            };
            line_items[li].text = format!("{prefix}{suffix}");
            let overhead = assemble(&head_text, &line_items).len();
            let budget = max_bytes.saturating_sub(overhead);
            line_items[li].text = format!("{prefix}{}{suffix}", utf8_head_tail(&raw, budget));
            text = assemble(&head_text, &line_items);
        }

        if text.len() > max_bytes {
            text = utf8_head_tail(&text, max_bytes);
            prompt_oversize = true;
        }
    }

    text = escape_leading_slash(&text);
    if text.len() > raw_max_bytes {
        text = utf8_head_tail(&text, raw_max_bytes);
        prompt_oversize = true;
    }

    stats.bytes = text.len();
    stats.dropped_blocks = collector.dropped_blocks;
    stats.prompt_oversize = prompt_oversize;

    let mut blocks = Vec::with_capacity(1 + image_blocks.len());
    if !text.is_empty() {
        blocks.push(PromptBlock::Text { text });
    }
    blocks.extend(image_blocks);

    let extracted_blocks: Vec<ExtractedBlock> = collector
        .extracted_order
        .into_iter()
        .filter_map(|id| collector.extracted_map.remove(&id))
        .collect();

    BuiltTurn {
        blocks,
        stats,
        instructions_fp,
        control_plane_fp: cp_fp,
        extracted_blocks,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn joined_text(turn: &BuiltTurn) -> String {
        turn.blocks
            .iter()
            .filter_map(|b| match b {
                PromptBlock::Text { text } => Some(text.as_str()),
                PromptBlock::Image { .. } => None,
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn client_msg_with_dir(dir: &str, question: &str) -> Value {
        json!({
            "role": "user",
            "content": format!(
                "<system-reminder>\nAs you answer the user's questions, you can use the following context:\n# Environment\n- Primary working directory: {dir}\nos=darwin\n</system-reminder>\n{question}"
            )
        })
    }

    #[tokio::test]
    async fn separated_plane_workspace_none_or_blank_preserves_default_behavior() {
        let body = json!({
            "messages": [client_msg_with_dir("/local/client-a", "Inspect crate")]
        });
        let baseline_hint = build_turn(
            &body,
            &TurnBuildOptions {
                runtime_hint: true,
                ..Default::default()
            },
            &MediaBudgets::default(),
        )
        .await;
        let blank_hint = build_turn(
            &body,
            &TurnBuildOptions {
                runtime_hint: true,
                plane_workspace_dir: Some("   \t  ".to_string()),
                ..Default::default()
            },
            &MediaBudgets::default(),
        )
        .await;
        let hint_text = joined_text(&baseline_hint);
        assert_eq!(joined_text(&blank_hint), hint_text);
        assert!(hint_text.contains(
            "Downstream harness working directory: /local/client-a (resolve all project file paths under this directory, not the upstream runtime's empty scratch workspace).\nRuntime context ("
        ));

        let no_hint = build_turn(
            &body,
            &TurnBuildOptions {
                runtime_hint: false,
                plane_workspace_dir: Some("".to_string()),
                ..Default::default()
            },
            &MediaBudgets::default(),
        )
        .await;
        assert!(!joined_text(&no_hint).contains("Downstream harness working directory:"));

        let msg = client_msg_with_dir("/local/client-a", "Inspect crate");
        assert_eq!(project_with_plane_workspace(&msg, None), project(&msg));
        assert_eq!(
            project_with_plane_workspace(&msg, Some("  \n\t ")),
            project(&msg)
        );
    }

    #[tokio::test]
    async fn separated_plane_workspace_overrides_client_dir_in_head() {
        let msg = client_msg_with_dir("/local/client-a", "Check Cargo.toml");
        let messages = [msg];
        assert_eq!(
            extract_workspace_dir(&runtime_of(&messages).environment).as_deref(),
            Some("/local/client-a")
        );

        let body = json!({ "messages": messages });
        let turn = build_turn(
            &body,
            &TurnBuildOptions {
                runtime_hint: true,
                plane_workspace_dir: Some("  /remote/plane-c/repo  ".to_string()),
                ..Default::default()
            },
            &MediaBudgets::default(),
        )
        .await;
        let text = joined_text(&turn);
        assert!(text.contains(
            "Downstream harness working directory: /remote/plane-c/repo (resolve all project file paths under this directory, not the upstream runtime's empty scratch workspace).\nRuntime context ("
        ));
        assert!(!text.contains("/local/client-a"));
    }

    #[tokio::test]
    async fn separated_plane_workspace_injects_when_client_has_no_dir() {
        let body = json!({
            "messages": [
                { "role": "user", "content": "Read README.md" }
            ]
        });
        let without_plane = build_turn(
            &body,
            &TurnBuildOptions {
                runtime_hint: true,
                ..Default::default()
            },
            &MediaBudgets::default(),
        )
        .await;
        assert!(!joined_text(&without_plane).contains("Downstream harness working directory:"));

        let with_plane = build_turn(
            &body,
            &TurnBuildOptions {
                runtime_hint: true,
                plane_workspace_dir: Some("/remote/plane-c/repo".to_string()),
                ..Default::default()
            },
            &MediaBudgets::default(),
        )
        .await;
        let text = joined_text(&with_plane);
        assert!(text.contains(
            "Downstream harness working directory: /remote/plane-c/repo (resolve all project file paths under this directory, not the upstream runtime's empty scratch workspace).\nRuntime context ("
        ));
    }

    #[tokio::test]
    async fn separated_plane_workspace_emits_when_runtime_hint_false_or_mid_session_switch() {
        let body = json!({
            "messages": [
                client_msg_with_dir("/local/client-a", "First question"),
                { "role": "assistant", "content": "First answer" },
                { "role": "user", "content": "Run tests on plane" }
            ]
        });
        let plane_b = build_turn(
            &body,
            &TurnBuildOptions {
                first: false,
                start: 2,
                include_assistant: false,
                runtime_hint: false,
                plane_workspace_dir: Some("/remote/plane-b/repo".to_string()),
                ..Default::default()
            },
            &MediaBudgets::default(),
        )
        .await;
        let b_text = joined_text(&plane_b);
        assert!(b_text.contains(
            "Downstream harness working directory: /remote/plane-b/repo (resolve all project file paths under this directory, not the upstream runtime's empty scratch workspace)."
        ));
        assert!(!b_text.contains("is not inlined"));
        assert!(!b_text.contains("/local/client-a"));

        let plane_c = build_turn(
            &body,
            &TurnBuildOptions {
                first: false,
                start: 2,
                include_assistant: false,
                runtime_hint: false,
                plane_workspace_dir: Some("/remote/plane-c/repo".to_string()),
                ..Default::default()
            },
            &MediaBudgets::default(),
        )
        .await;
        let c_text = joined_text(&plane_c);
        assert!(c_text.contains(
            "Downstream harness working directory: /remote/plane-c/repo (resolve all project file paths under this directory, not the upstream runtime's empty scratch workspace)."
        ));
        assert!(!c_text.contains("/remote/plane-b/repo"));
        assert!(!c_text.contains("is not inlined"));
    }

    #[test]
    fn separated_plane_workspace_project_rewrites_supported_formats() {
        let first_line = json!({
            "role": "user",
            "content": "Primary working directory: /local/a"
        });
        assert_eq!(
            project_with_plane_workspace(&first_line, Some("  /remote/c  ")),
            "user\0Primary working directory: /remote/c\0"
        );

        let mixed = json!({
            "role": "user",
            "content": concat!(
                "  - Primary working directory: /local/a\r\n",
                "-- Working directory: /local/b\n",
                "Working directory:   \n",
                "Note: Working directory: /keep-inline-prose\n",
                "Context <cwd> /local/d </cwd> and <cwd>/local/e</cwd> and <cwd></cwd>\n",
                "Downstream harness working directory: /local/f (copy) (resolve all project file paths under this directory, not the upstream runtime's empty scratch workspace).\n",
                "Downstream harness working directory: /local/g"
            ),
            "tool_calls": [
                {
                    "function": {
                        "name": "Read",
                        "arguments": "{\"path\":\"<cwd>/do-not-touch</cwd>\"}"
                    }
                }
            ]
        });
        let projected = project_with_plane_workspace(&mixed, Some("/remote/$1/ws"));
        let expected_text = concat!(
            "  - Primary working directory: /remote/$1/ws\r\n",
            "-- Working directory: /remote/$1/ws\n",
            "Working directory:   \n",
            "Note: Working directory: /keep-inline-prose\n",
            "Context <cwd>/remote/$1/ws</cwd> and <cwd>/remote/$1/ws</cwd> and <cwd></cwd>\n",
            "Downstream harness working directory: /remote/$1/ws (resolve all project file paths under this directory, not the upstream runtime's empty scratch workspace).\n",
            "Downstream harness working directory: /remote/$1/ws"
        );
        assert_eq!(
            projected,
            format!("user\0{expected_text}\0Read:{{\"path\":\"<cwd>/do-not-touch</cwd>\"}}")
        );

        let array_msg = json!({
            "role": "user",
            "content": [
                { "type": "text", "text": "Working directory: /local/arr" },
                { "type": "text", "text": "Inline <cwd>/local/arr2</cwd>" }
            ]
        });
        assert_eq!(
            project_with_plane_workspace(&array_msg, Some("/remote/c")),
            "user\0Working directory: /remote/c\nInline <cwd>/remote/c</cwd>\0"
        );
    }

    fn four_line_task_reminder(inner_xmls: &str) -> String {
        format!(
            "<system-reminder>\n[SYSTEM NOTIFICATION - NOT USER INPUT]\nThis is an automated background-task event, NOT a message from the user.\nDo NOT interpret this as user acknowledgement, confirmation, or response to any pending question.\nNo human input has been received; continue only if needed.\n{inner_xmls}\n</system-reminder>"
        )
    }

    #[test]
    fn wo_01_8_strips_4line_preamble_10k_notification_after_4k_read() {
        let mut read_body = String::new();
        let mut line = 1usize;
        while read_body.len() < 4096 {
            read_body.push_str(&format!(
                "{line}\tpub fn sample_{line}() {{ /* read payload */ }}\n"
            ));
            line += 1;
        }
        let read_body = read_body.trim_end().to_string();
        assert!(read_body.len() >= 4096);

        let padding = "x".repeat(10_240);
        let tn_xml = format!(
            "<task-notification><task-id>task-123</task-id><status>completed</status><summary>done {padding}</summary></task-notification>"
        );
        assert!(tn_xml.len() > 10_240);

        let raw = format!("{read_body}\n\n{}\n", four_line_task_reminder(&tn_xml));
        let (clean, notices) = extract_trailing_tool_task_notifications(&raw);
        assert_eq!(clean, read_body);
        assert_eq!(notices.len(), 1);
        let blk = &notices[0];
        assert_eq!(blk.block_id, format!("tn-{}", &digest16(&tn_xml)[..12]));
        assert_eq!(blk.kind, "task-notice");
        assert_eq!(blk.scope.as_deref(), Some("task"));
        assert_eq!(
            blk.label.as_deref(),
            Some("Task notification task-123 (completed)")
        );
        assert_eq!(blk.bytes, tn_xml.len());
        assert_eq!(blk.raw, tn_xml);

        let mixed_tn = "<TASK-NOTIFICATION><TASK-ID>task-ci</TASK-ID><STATUS>failed</STATUS><SUMMARY>boom</SUMMARY></TASK-NOTIFICATION>";
        let mixed_raw = format!(
            "ok\n<SYSTEM-REMINDER>\n[system notification - not user input]\n{mixed_tn}\n</System-Reminder>"
        );
        let (mixed_clean, mixed_notices) = extract_trailing_tool_task_notifications(&mixed_raw);
        assert_eq!(mixed_clean, "ok");
        assert_eq!(mixed_notices.len(), 1);
        assert_eq!(
            mixed_notices[0].label.as_deref(),
            Some("Task notification task-ci (failed)")
        );
        assert_eq!(mixed_notices[0].raw, mixed_tn);
    }

    #[test]
    fn wo_01_8_strips_multiple_trailing_task_notifications_in_order() {
        let tn1 = "<task-notification><task-id>task-1</task-id><status>completed</status><summary>first</summary></task-notification>";
        let tn2 = "<task-notification><task-id>task-2</task-id><status>failed</status><summary>second</summary></task-notification>";
        let body = "1\talpha\n2\tbeta";
        let raw = format!(
            "{body}\n\n{}\n\n{}\n",
            four_line_task_reminder(tn1),
            four_line_task_reminder(tn2)
        );
        let (clean, notices) = extract_trailing_tool_task_notifications(&raw);
        assert_eq!(clean, body);
        assert_eq!(notices.len(), 2);
        assert_eq!(notices[0].raw, tn1);
        assert_eq!(notices[1].raw, tn2);
        assert_eq!(notices[0].block_id, format!("tn-{}", &digest16(tn1)[..12]));
        assert_eq!(notices[1].block_id, format!("tn-{}", &digest16(tn2)[..12]));

        let invalid_tn = "<task-notification><task-id>task-missing-status</task-id><summary>skip</summary></task-notification>";
        let grouped_raw = format!(
            "{body}\n{}",
            four_line_task_reminder(&format!("{tn1}\n{invalid_tn}\n{tn2}"))
        );
        let (grouped_clean, grouped_notices) =
            extract_trailing_tool_task_notifications(&grouped_raw);
        assert_eq!(grouped_clean, body);
        assert_eq!(grouped_notices.len(), 2);
        assert_eq!(grouped_notices[0].raw, tn1);
        assert_eq!(grouped_notices[1].raw, tn2);
    }

    #[test]
    fn wo_01_8_preserves_trailing_post_tool_use_reminder_and_strips_preceding_notice() {
        let body = "1\tcommand output";
        let tn = "<task-notification><task-id>task-post</task-id><status>completed</status><summary>ok</summary></task-notification>";
        let post_hook = "<system-reminder>\nPostToolUse hook additional context: lint passed\n</system-reminder>";
        let raw = format!("{body}\n\n{}\n{post_hook}\n", four_line_task_reminder(tn));
        let (clean, notices) = extract_trailing_tool_task_notifications(&raw);
        assert_eq!(clean, format!("{body}\n{post_hook}\n"));
        assert!(!clean.contains("<task-notification>"));
        assert!(!clean.contains("NOT USER INPUT"));
        assert_eq!(notices.len(), 1);
        assert_eq!(notices[0].raw, tn);

        let no_marker = format!("{body}\n<system-reminder>\n{tn}\n</system-reminder>\n{post_hook}");
        let (nm_clean, nm_notices) = extract_trailing_tool_task_notifications(&no_marker);
        assert_eq!(nm_clean, no_marker);
        assert!(nm_notices.is_empty());

        let blank_status = "<task-notification><task-id>task-blank</task-id><status>   </status></task-notification>";
        let invalid_only = format!("{body}\n{}", four_line_task_reminder(blank_status));
        let (inv_clean, inv_notices) = extract_trailing_tool_task_notifications(&invalid_only);
        assert_eq!(inv_clean, invalid_only);
        assert!(inv_notices.is_empty());

        let mid_notice = format!(
            "{body}\n{}\ntrailing tool stdout",
            four_line_task_reminder(tn)
        );
        let (mid_clean, mid_notices) = extract_trailing_tool_task_notifications(&mid_notice);
        assert_eq!(mid_clean, mid_notice);
        assert!(mid_notices.is_empty());

        let unclosed_prefix = format!(
            "// literal <system-reminder> without close\n{body}\n{}",
            four_line_task_reminder(tn)
        );
        let (up_clean, up_notices) = extract_trailing_tool_task_notifications(&unclosed_prefix);
        assert_eq!(
            up_clean,
            format!("// literal <system-reminder> without close\n{body}")
        );
        assert_eq!(up_notices.len(), 1);
        assert_eq!(up_notices[0].raw, tn);
    }

    #[test]
    fn wo_01_8_does_not_misclassify_source_code_literal_task_notification() {
        let source = concat!(
            "1\t#[test]\n",
            "2\tfn keeps_task_pointer_literal() {\n",
            "3\t    let doc = \"Use `<system-reminder>` for hooks\";\n",
            "4\t    let ptr = \"[task-notification block=tn-edb5ea2bb17b]\";\n",
            "5\t    let xml = \"<system-reminder>\\n[SYSTEM NOTIFICATION - NOT USER INPUT]\\n<task-notification><task-id>fake</task-id><status>completed</status></task-notification>\\n</system-reminder>\";\n",
            "6\t    assert!(ptr.contains(\"tn-edb5ea2bb17b\") && !doc.is_empty() && !xml.is_empty());\n",
            "7\t}"
        );
        let (clean, notices) = extract_trailing_tool_task_notifications(source);
        assert_eq!(clean, source);
        assert!(notices.is_empty());
    }

    #[test]
    fn wo_01_8_extract_context_blocks_collects_and_dedups_tool_and_user_notices() {
        let tn1 = "<task-notification><task-id>t1</task-id><status>completed</status><summary>one</summary></task-notification>";
        let tn2 = "<task-notification><task-id>t2</task-id><status>failed</status><summary>two</summary></task-notification>";
        let tn3 = "<task-notification><task-id>t3</task-id><status>completed</status><summary>three</summary></task-notification>";
        let messages = vec![
            json!({
                "role": "user",
                "content": format!("Check status\n{}", four_line_task_reminder(tn1))
            }),
            json!({
                "role": "tool",
                "content": format!("1\tread\n{}\n{}", four_line_task_reminder(tn1), four_line_task_reminder(tn2))
            }),
            json!({
                "role": "tool",
                "content": [
                    { "type": "text", "text": "2\tpart-a" },
                    { "type": "text", "text": format!("{}\n{}", four_line_task_reminder(tn2), four_line_task_reminder(tn3)) }
                ]
            }),
            json!({
                "role": "tool",
                "content": "3\tlet ptr = \"[task-notification block=tn-edb5ea2bb17b]\";"
            }),
        ];
        let blocks = extract_context_blocks(&messages);
        let ids: Vec<String> = blocks.iter().map(|b| b.block_id.clone()).collect();
        assert_eq!(
            ids,
            vec![
                format!("tn-{}", &digest16(tn1)[..12]),
                format!("tn-{}", &digest16(tn2)[..12]),
                format!("tn-{}", &digest16(tn3)[..12]),
            ]
        );
        assert!(blocks.iter().all(|b| b.kind == "task-notice"));
    }

    #[tokio::test]
    async fn wo_01_8_build_turn_renders_tool_notice_pointer_without_ghost_refs() {
        let padding = "p".repeat(1024);
        let tn1 = format!(
            "<task-notification><task-id>bg-1</task-id><status>completed</status><summary>matched {padding}</summary></task-notification>"
        );
        let tn2 = format!(
            "<task-notification><task-id>bg-2</task-id><status>failed</status><summary>orphan {padding}</summary></task-notification>"
        );
        let id1 = format!("tn-{}", &digest16(&tn1)[..12]);
        let id2 = format!("tn-{}", &digest16(&tn2)[..12]);
        let body = json!({
            "messages": [
                { "role": "user", "content": "Run checks" },
                {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {
                            "id": "call_1",
                            "type": "function",
                            "function": { "name": "Read", "arguments": "{\"path\":\"a.rs\"}" }
                        }
                    ]
                },
                {
                    "role": "tool",
                    "tool_call_id": "call_1",
                    "content": format!("1\tpub fn a() {{}}\n\n{}", four_line_task_reminder(&tn1))
                },
                {
                    "role": "tool",
                    "tool_call_id": "orphan_call",
                    "content": format!("2\tpub fn b() {{}}\n\n{}", four_line_task_reminder(&tn2))
                }
            ]
        });

        let with_cb = build_turn(
            &body,
            &TurnBuildOptions {
                context_block_available: true,
                ..Default::default()
            },
            &MediaBudgets::default(),
        )
        .await;
        let with_cb_text = joined_text(&with_cb);
        assert!(with_cb_text.contains("1\tpub fn a() {}"));
        assert!(with_cb_text.contains("2\tpub fn b() {}"));
        assert!(with_cb_text.contains(&format!("[task-notification block={id1}]")));
        assert!(with_cb_text.contains(&format!("[task-notification block={id2}]")));
        assert!(!with_cb_text.contains(&padding));
        assert!(!with_cb_text.contains("<task-notification>"));
        assert!(!with_cb_text.contains("NOT USER INPUT"));
        let extracted_ids: HashSet<&str> = with_cb
            .extracted_blocks
            .iter()
            .map(|b| b.block_id.as_str())
            .collect();
        assert!(extracted_ids.contains(id1.as_str()));
        assert!(extracted_ids.contains(id2.as_str()));

        let without_cb = build_turn(
            &body,
            &TurnBuildOptions {
                context_block_available: false,
                ..Default::default()
            },
            &MediaBudgets::default(),
        )
        .await;
        let without_cb_text = joined_text(&without_cb);
        assert!(without_cb_text.contains("1\tpub fn a() {}"));
        assert!(without_cb_text.contains("2\tpub fn b() {}"));
        assert!(without_cb_text.contains("[omitted background task notification]"));
        assert!(!without_cb_text.contains("[task-notification block="));
        assert!(!without_cb_text.contains("tn-"));
        assert!(!without_cb_text.contains("cb-"));
        assert!(!without_cb_text.contains(&padding));
        assert!(!without_cb_text.contains("<task-notification>"));
        assert!(!without_cb_text.contains("NOT USER INPUT"));
    }

    #[test]
    fn wo_01_8_contains_ascii_ci_empty_needle_and_overlapping_balanced_tags() {
        assert!(contains_ascii_ci("abc", ""));
        assert!(contains_ascii_ci("", ""));
        assert_eq!(find_balanced_tag_spans_ci("axaxa", "a", "xa"), vec![(0, 3)]);
    }

    #[test]
    fn wo_01_8_strips_surrounding_notices_around_preserved_reminder() {
        let tn1 = "<task-notification><task-id>s1</task-id><status>completed</status><summary>first</summary></task-notification>";
        let tn2 = "<task-notification><task-id>s2</task-id><status>failed</status><summary>second</summary></task-notification>";
        let post_hook =
            "<system-reminder>\nPostToolUse hook additional context: ok\n</system-reminder>";

        let raw = format!(
            "  1\talpha\n\n{}\n{post_hook}\n{}\n",
            four_line_task_reminder(tn1),
            four_line_task_reminder(tn2)
        );
        let (clean, notices) = extract_trailing_tool_task_notifications(&raw);
        assert_eq!(clean, format!("  1\talpha\n{post_hook}"));
        assert_eq!(notices.len(), 2);
        assert_eq!(notices[0].raw, tn1);
        assert_eq!(notices[1].raw, tn2);

        let leading_removed = format!(
            "{}\n{post_hook}\n{}\n",
            four_line_task_reminder(tn1),
            four_line_task_reminder(tn2)
        );
        let (lead_clean, lead_notices) = extract_trailing_tool_task_notifications(&leading_removed);
        assert_eq!(lead_clean, post_hook);
        assert_eq!(lead_notices.len(), 2);
    }

    #[test]
    fn wo_01_8_extract_context_blocks_reads_unique_user_string_and_text_parts() {
        let tn_str = "<task-notification><task-id>u-str</task-id><status>completed</status><summary>from string</summary></task-notification>";
        let tn_arr = "<task-notification><task-id>u-arr</task-id><status>failed</status><summary>from text part</summary></task-notification>";
        let tn_skip = "<task-notification><task-id>u-skip</task-id><status>completed</status><summary>from non-text part</summary></task-notification>";
        let messages = vec![
            json!({
                "role": "user",
                "content": four_line_task_reminder(tn_str)
            }),
            json!({
                "role": "user",
                "content": [
                    { "type": "text", "text": four_line_task_reminder(tn_arr) },
                    { "type": "image_url", "text": four_line_task_reminder(tn_skip) }
                ]
            }),
        ];
        let ids: Vec<String> = extract_context_blocks(&messages)
            .into_iter()
            .map(|b| b.block_id)
            .collect();
        assert_eq!(
            ids,
            vec![
                format!("tn-{}", &digest16(tn_str)[..12]),
                format!("tn-{}", &digest16(tn_arr)[..12]),
            ]
        );
    }

    #[test]
    fn wo_01_8_client_session_of_extracts_anthropic_metadata_session_id() {
        let empty = BTreeMap::new();

        // JSON metadata.user_id with session_id / sessionId / fallback / trim.
        assert_eq!(
            client_session_of(
                &empty,
                &json!({
                    "metadata": {
                        "user_id": "{\"device_id\":\"d1\",\"session_id\":\"sess-json-123\"}"
                    }
                })
            ),
            "sess-json-123"
        );
        assert_eq!(
            client_session_of(
                &empty,
                &json!({
                    "metadata": {
                        "user_id": "{\"device_id\":\"d1\",\"sessionId\":\"sess-camel-456\"}"
                    }
                })
            ),
            "sess-camel-456"
        );
        assert_eq!(
            client_session_of(
                &empty,
                &json!({
                    "metadata": {
                        "user_id": "  {\"session_id\":\"  \",\"sessionId\":\"  sess-fb  \"}  "
                    }
                })
            ),
            "sess-fb"
        );

        // Legacy Claude Code format: last `_session_` segment wins.
        assert_eq!(
            client_session_of(
                &empty,
                &json!({
                    "metadata": {
                        "user_id": "user_abc_account_123_session_550e8400-e29b"
                    }
                })
            ),
            "550e8400-e29b"
        );
        assert_eq!(
            client_session_of(
                &empty,
                &json!({
                    "metadata": {
                        "user_id": "user_abc_session_old_session_new-uuid"
                    }
                })
            ),
            "new-uuid"
        );

        // Reject account-only or blank session_id values (avoid cross-chat collision).
        for bad in [
            json!({ "metadata": { "user_id": "user_only_no_session" } }),
            json!({ "metadata": { "user_id": "{\"session_id\":\"   \"}" } }),
            json!({ "metadata": { "user_id": "{\"device_id\":\"d_session_leak\"}" } }),
            json!({ "metadata": { "user_id": "{\"session_id\":123}" } }),
            json!({ "metadata": { "user_id": "user_abc_session_   " } }),
            json!({ "metadata": { "user_id": 42 } }),
            json!({ "metadata": "not-an-object" }),
            json!({}),
        ] {
            assert_eq!(client_session_of(&empty, &bad), "", "body={bad}");
        }

        // Preserve existing header and top-level precedence over metadata.user_id.
        let mut headers = BTreeMap::new();
        headers.insert("x-session-id".to_string(), "hdr-sess".to_string());
        let with_all = json!({
            "prompt_cache_key": "pck-sess",
            "user": "top-user",
            "metadata": { "user_id": "{\"session_id\":\"meta-sess\"}" }
        });
        assert_eq!(client_session_of(&headers, &with_all), "hdr-sess");
        assert_eq!(client_session_of(&empty, &with_all), "pck-sess");
        assert_eq!(
            client_session_of(
                &empty,
                &json!({
                    "user": "top-user",
                    "metadata": { "user_id": "{\"session_id\":\"meta-sess\"}" }
                })
            ),
            "top-user"
        );

        // Truncate extracted session_id to 128 chars (both JSON and legacy paths, UTF-8 safe).
        let long_ascii = "a".repeat(150);
        let long_utf8 = "界".repeat(140);
        let expected_ascii: String = long_ascii.chars().take(128).collect();
        let expected_utf8: String = long_utf8.chars().take(128).collect();
        assert_eq!(
            client_session_of(
                &empty,
                &json!({
                    "metadata": {
                        "user_id": json!({ "session_id": long_ascii }).to_string()
                    }
                })
            ),
            expected_ascii
        );
        assert_eq!(
            client_session_of(
                &empty,
                &json!({
                    "metadata": {
                        "user_id": format!("user_abc_session_{long_utf8}")
                    }
                })
            ),
            expected_utf8
        );
    }

    #[test]
    fn wo_01_8_extract_trailing_tool_graft_token_basic_and_priority() {
        let t1 = "mgraft_0123456789abcdef01234567";
        let t2 = "mgraft_fedcba9876543210fedcba98";

        // Single trailing tool message with string JSON content.
        assert_eq!(
            extract_trailing_tool_graft_token(&[
                json!({ "role": "user", "content": "hi" }),
                json!({
                    "role": "tool",
                    "content": format!(r#"{{"activated":true,"graftToken":"{t1}"}}"#)
                }),
            ]),
            Some(t1.to_string())
        );

        // Content block array: reads text parts, ignores non-text parts.
        assert_eq!(
            extract_trailing_tool_graft_token(&[json!({
                "role": "tool",
                "content": [
                    { "type": "text", "text": format!("token: {t1}") },
                    { "type": "image_url", "text": t2 }
                ]
            })]),
            Some(t1.to_string())
        );
        assert_eq!(
            extract_trailing_tool_graft_token(&[json!({
                "role": "tool",
                "content": [{ "type": "image_url", "text": t1 }]
            })]),
            None
        );

        // Multiple valid tokens in one message: last (newest) wins; trailing invalid token skipped.
        assert_eq!(
            extract_trailing_tool_graft_token(&[json!({
                "role": "tool",
                "content": format!("first={t1} second={t2}")
            })]),
            Some(t2.to_string())
        );
        assert_eq!(
            extract_trailing_tool_graft_token(&[json!({
                "role": "tool",
                "content": format!("valid={t1} bad=mgraft_0123")
            })]),
            Some(t1.to_string())
        );

        // Two trailing tool messages: newest message wins; falls back to earlier trailing tool message.
        assert_eq!(
            extract_trailing_tool_graft_token(&[
                json!({ "role": "assistant", "content": "calling tools" }),
                json!({ "role": "tool", "content": t1 }),
                json!({ "role": "tool", "content": t2 }),
            ]),
            Some(t2.to_string())
        );
        assert_eq!(
            extract_trailing_tool_graft_token(&[
                json!({ "role": "assistant", "content": "calling tools" }),
                json!({ "role": "tool", "content": t1 }),
                json!({ "role": "tool", "content": "no token here" }),
            ]),
            Some(t1.to_string())
        );

        // Bare token and non-ASCII neighboring chars match cleanly.
        assert_eq!(
            extract_trailing_tool_graft_token(&[json!({ "role": "tool", "content": t1 })]),
            Some(t1.to_string())
        );
        assert_eq!(
            extract_trailing_tool_graft_token(&[json!({
                "role": "tool",
                "content": format!("令牌{t1}已激活")
            })]),
            Some(t1.to_string())
        );
    }

    #[test]
    fn wo_01_8_extract_trailing_tool_graft_token_rejects_non_trailing_and_bad_boundaries() {
        let valid = "mgraft_0123456789abcdef01234567";

        // Empty slice and non-trailing/non-tool roles.
        assert_eq!(extract_trailing_tool_graft_token(&[]), None);
        assert_eq!(
            extract_trailing_tool_graft_token(&[
                json!({ "role": "tool", "content": valid }),
                json!({ "role": "user", "content": "next turn" }),
            ]),
            None
        );
        assert_eq!(
            extract_trailing_tool_graft_token(&[
                json!({ "role": "tool", "content": valid }),
                json!({ "role": "assistant", "content": "done" }),
            ]),
            None
        );
        assert_eq!(
            extract_trailing_tool_graft_token(&[json!({ "role": "user", "content": valid })]),
            None
        );
        assert_eq!(
            extract_trailing_tool_graft_token(&[json!({ "role": "assistant", "content": valid })]),
            None
        );
        // Must not cross an intervening non-tool message into older tool history.
        assert_eq!(
            extract_trailing_tool_graft_token(&[
                json!({ "role": "tool", "content": valid }),
                json!({ "role": "assistant", "content": "old turn" }),
                json!({ "role": "tool", "content": "unrelated output" }),
            ]),
            None
        );

        // Invalid length, case, non-hex chars, missing content, and word boundaries.
        for bad in [
            "mgraft_0123456789abcdef0123456",   // 23 hex chars
            "mgraft_0123456789abcdef012345678", // 25 hex chars
            "mgraft_0123456789ABCDEF01234567",  // uppercase hex
            "mgraft_0123456789abcdef0123456g",  // non-hex char
            "xmgraft_0123456789abcdef01234567", // leading letter
            "0mgraft_0123456789abcdef01234567", // leading digit
            "_mgraft_0123456789abcdef01234567", // leading underscore
            "mgraft_0123456789abcdef01234567_", // trailing underscore
            "mgraft_0123456789abcdef01234567g", // trailing letter
        ] {
            assert_eq!(
                extract_trailing_tool_graft_token(&[json!({ "role": "tool", "content": bad })]),
                None,
                "bad={bad}"
            );
        }
        assert_eq!(
            extract_trailing_tool_graft_token(&[json!({ "role": "tool" })]),
            None
        );
        assert_eq!(
            extract_trailing_tool_graft_token(&[json!({ "role": "tool", "content": null })]),
            None
        );
    }
}
