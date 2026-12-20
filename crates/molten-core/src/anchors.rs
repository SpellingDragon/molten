use std::collections::{BTreeMap, HashSet};
use std::sync::LazyLock;

use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::history::{body_messages, split_runtime};
use crate::spill::cap_json_string;

static EPHEMERAL_COMPACTION_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^you are now acting as a compaction engine").expect("valid regex")
});
static EPHEMERAL_TITLE_RES: LazyLock<Vec<Regex>> = LazyLock::new(|| {
    vec![
        Regex::new(r"^create a concise title for an ai coding-assistant session").unwrap(),
        Regex::new(r"^generate the session title from this json array").unwrap(),
        Regex::new(r"^update the session title from this json object").unwrap(),
        Regex::new(
            r"^you are an expert conversation summarizer\.\s+your goal is to create a concise,\s+2-5 word title\b",
        )
        .unwrap(),
    ]
});
static EPHEMERAL_SUGGESTION_RES: LazyLock<Vec<Regex>> = LazyLock::new(|| {
    vec![
        Regex::new(r"^(?:you are (?:the|a) )?suggestion engine for an ai assistant's input box")
            .unwrap(),
        Regex::new(
            r"^(?:\[\s*)?(?:this is an?\s+)?app-generated request for a suggested next user message",
        )
        .unwrap(),
    ]
});
static EPHEMERAL_SKILL_SUGGESTION_RES: LazyLock<Vec<Regex>> = LazyLock::new(|| {
    vec![
        Regex::new(r"^review this conversation and suggest durable skill improvements").unwrap(),
        Regex::new(
            r"^(?:please\s+)?evaluate whether the conversation produced a durable skill improvement",
        )
        .unwrap(),
    ]
});
static EPHEMERAL_RECAP_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^you are writing a brief session recap for the qoder task monitor").unwrap()
});

static DSH_COMPACTION_HEAD_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^you are performing a context checkpoint compaction\b").unwrap());
static DSH_TIMELINE_REPORT_HEAD_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^write a timeline report for \d{4}-\d{2}-\d{2}t").unwrap());
static DSH_AUTO_REVIEW_HEAD_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"^review_policy\s+you are the final authorization reviewer for exactly one pending tool call\b",
    )
    .unwrap()
});

static QODER_COMPACTION_HEAD_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^this message is an internal compaction instruction\b").unwrap());
static QODER_COMPACTION_CRITICAL_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^critical:\s*respond with text only\.\s*do not call any tools\.").unwrap()
});
static QODER_COMPACTION_BULLET_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?:^|\n)[ \t]*(?:[-*][ \t]+)?this message is an internal compaction instruction\b")
        .unwrap()
});

static READ_IMAGE_SYNTHETIC_LINE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)^(?:\[(?:From the result of Read\b[^\]]*|Image from Read\b[^\]]*)\]|Attached image\(s\) from tool result:)$",
    )
    .unwrap()
});
static PI_AI_TOOL_IMAGE_LINE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)^Attached image\(s\) from tool result:$").unwrap());
static READ_IMAGE_TOOL_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)^(?:read|read_image|read_file)$").unwrap());
static TASK_NOTICE_PTR_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\[task-notification block=[a-z0-9_-]+\]").unwrap());
static DATA_IMAGE_URL_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?is)^data:(image/[a-z0-9.+-]+);base64,([a-z0-9+/=\s]+)$").unwrap()
});
static IMAGE_MIME_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)^image/[a-z0-9.+-]+$").unwrap());
static FENCE_HEAD_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^(`{3,}|~{3,})").unwrap());
static SENSITIVE_X_HEADER_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)auth|token|key|secret|cookie|session|pass|cred|sig|jwt|bearer").unwrap()
});

const INTERRUPT_SUMMARY_ITEM_MAX: usize = 1000;
const INTERRUPT_SUMMARY_TOTAL_MAX: usize = 4000;

fn utf8_safe_prefix_end(buf: &[u8], max_bytes: usize) -> usize {
    let mut end = max_bytes.min(buf.len());
    if end >= buf.len() || end == 0 {
        return end;
    }
    let mut back = 0;
    while end > 0 && back < 3 && (buf[end] & 0xc0) == 0x80 {
        end -= 1;
        back += 1;
    }
    end
}

pub fn utf8_truncate(s: &str, max_bytes: usize, suffix: &str) -> String {
    if max_bytes == 0 {
        return String::new();
    }
    let buf = s.as_bytes();
    if buf.len() <= max_bytes {
        return s.to_string();
    }
    let suffix_bytes = suffix.len();
    if max_bytes <= suffix_bytes {
        let end = utf8_safe_prefix_end(buf, max_bytes);
        return String::from_utf8_lossy(&buf[..end]).into_owned();
    }
    let end = utf8_safe_prefix_end(buf, max_bytes - suffix_bytes);
    format!("{}{suffix}", String::from_utf8_lossy(&buf[..end]))
}

pub fn clean_single_line(s: &str) -> String {
    let mapped: String = s
        .chars()
        .map(|c| {
            if (c as u32) <= 0x1f || (c as u32) == 0x7f {
                ' '
            } else {
                c
            }
        })
        .collect();
    mapped.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub fn tool_text(content: &Value) -> String {
    if let Some(s) = content.as_str() {
        return s.to_string();
    }
    let Some(arr) = content.as_array() else {
        return String::new();
    };
    let mut parts = Vec::new();
    for p in arr {
        let Some(obj) = p.as_object() else {
            continue;
        };
        let Some(text) = obj.get("text").and_then(Value::as_str) else {
            continue;
        };
        let ty = obj.get("type").and_then(Value::as_str).unwrap_or("");
        if ty.is_empty() || ty == "text" || ty == "input_text" || ty == "output_text" {
            parts.push(text);
        }
    }
    parts.join("\n")
}

pub fn is_image_part(p: &Value) -> bool {
    p.get("type")
        .and_then(Value::as_str)
        .is_some_and(|t| t == "image_url" || t == "input_image" || t == "image")
}

pub fn has_image_part(content: &Value) -> bool {
    content
        .as_array()
        .is_some_and(|arr| arr.iter().any(is_image_part))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InlineImageBlock {
    #[serde(rename = "type")]
    pub block_type: String,
    pub mime_type: String,
    pub data: String,
    #[serde(skip)]
    pub bytes: usize,
}

pub fn extract_inline_image_block(p: &Value) -> Option<InlineImageBlock> {
    if !is_image_part(p) {
        return None;
    }
    let parse_data_url = |url: &str| -> Option<InlineImageBlock> {
        let caps = DATA_IMAGE_URL_RE.captures(url.trim())?;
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
        Some(InlineImageBlock {
            block_type: "image".to_string(),
            mime_type: mime,
            data,
            bytes,
        })
    };

    let ty = p.get("type").and_then(Value::as_str).unwrap_or("");
    if ty == "image_url" || ty == "input_image" {
        let url = p
            .get("image_url")
            .and_then(|v| v.as_str().or_else(|| v.get("url").and_then(Value::as_str)))?;
        return parse_data_url(url);
    }
    let raw_mime = p
        .get("mimeType")
        .or_else(|| p.get("media_type"))
        .and_then(Value::as_str);
    if let (Some(data_raw), Some(mime)) = (p.get("data").and_then(Value::as_str), raw_mime)
        && IMAGE_MIME_RE.is_match(mime)
    {
        let data: String = data_raw.chars().filter(|c| !c.is_whitespace()).collect();
        if !data.is_empty() {
            let bytes = (data.len() * 3) / 4;
            return Some(InlineImageBlock {
                block_type: "image".to_string(),
                mime_type: mime.to_ascii_lowercase(),
                data,
                bytes,
            });
        }
    }
    if let Some(src) = p.get("source")
        && src.get("type").and_then(Value::as_str) == Some("base64")
        && let Some(data_raw) = src.get("data").and_then(Value::as_str)
    {
        let src_mime = src
            .get("media_type")
            .or_else(|| src.get("mimeType"))
            .and_then(Value::as_str);
        if let Some(mime) = src_mime
            && IMAGE_MIME_RE.is_match(mime)
        {
            let data: String = data_raw.chars().filter(|c| !c.is_whitespace()).collect();
            if !data.is_empty() {
                let bytes = (data.len() * 3) / 4;
                return Some(InlineImageBlock {
                    block_type: "image".to_string(),
                    mime_type: mime.to_ascii_lowercase(),
                    data,
                    bytes,
                });
            }
        }
    }
    if let Some(url) = p.get("url").and_then(Value::as_str) {
        return parse_data_url(url);
    }
    None
}

#[derive(Debug, Clone)]
pub struct SuspendedCallMeta {
    pub index: usize,
    pub name: String,
    pub is_live: bool,
}

#[derive(Debug, Clone)]
pub struct ReadImageClassification {
    pub is_read_image: bool,
    pub direct_blocks: Vec<InlineImageBlock>,
    pub target_call_index: Option<usize>,
}

pub fn classify_read_image_followup(
    suspended_calls: &[SuspendedCallMeta],
    extra_users: &[Value],
    max_latest_images: usize,
    max_image_bytes: usize,
    max_turn_media_bytes: usize,
) -> ReadImageClassification {
    let empty = || ReadImageClassification {
        is_read_image: false,
        direct_blocks: Vec::new(),
        target_call_index: None,
    };
    if extra_users.is_empty() {
        return empty();
    }
    let read_calls: Vec<&SuspendedCallMeta> = suspended_calls
        .iter()
        .filter(|c| READ_IMAGE_TOOL_RE.is_match(&c.name))
        .collect();
    let mut total_images = 0usize;
    let mut total_bytes = 0usize;
    let mut all_inline = true;
    let mut has_explicit_marker = false;
    let mut direct_blocks = Vec::new();

    for msg in extra_users {
        let Some(content_arr) = msg.get("content").and_then(Value::as_array) else {
            return empty();
        };
        let img_parts: Vec<&Value> = content_arr.iter().filter(|p| is_image_part(p)).collect();
        if img_parts.is_empty() {
            return empty();
        }
        let has_other_non_text = content_arr.iter().any(|p| {
            let Some(obj) = p.as_object() else {
                return false;
            };
            if is_image_part(p) {
                return false;
            }
            let has_text = obj.get("text").is_some_and(Value::is_string);
            let ty = obj.get("type").and_then(Value::as_str).unwrap_or("");
            !(has_text
                && (ty.is_empty() || ty == "text" || ty == "input_text" || ty == "output_text"))
        });
        if has_other_non_text {
            return empty();
        }
        let split = split_runtime(&tool_text(msg.get("content").unwrap_or(&Value::Null)));
        let body_text = TASK_NOTICE_PTR_RE
            .replace_all(&split.body, "")
            .trim()
            .to_string();
        if !body_text.is_empty() {
            let lines: Vec<&str> = body_text
                .lines()
                .map(str::trim)
                .filter(|l| !l.is_empty())
                .collect();
            if !lines
                .iter()
                .all(|l| READ_IMAGE_SYNTHETIC_LINE_RE.is_match(l))
            {
                return empty();
            }
            if lines.iter().any(|l| PI_AI_TOOL_IMAGE_LINE_RE.is_match(l)) {
                has_explicit_marker = true;
            }
        }
        for p in img_parts {
            total_images += 1;
            let Some(inline) = extract_inline_image_block(p) else {
                all_inline = false;
                continue;
            };
            if inline.bytes > max_image_bytes {
                all_inline = false;
                continue;
            }
            total_bytes += inline.bytes;
            if total_images > max_latest_images || total_bytes > max_turn_media_bytes {
                all_inline = false;
                continue;
            }
            direct_blocks.push(inline);
        }
    }

    if read_calls.is_empty() && (!has_explicit_marker || suspended_calls.is_empty()) {
        return empty();
    }
    let live_read_call = read_calls
        .iter()
        .find(|c| c.is_live)
        .map(|c| c.index)
        .or_else(|| {
            if has_explicit_marker {
                suspended_calls.iter().find(|c| c.is_live).map(|c| c.index)
            } else {
                None
            }
        });

    ReadImageClassification {
        is_read_image: true,
        direct_blocks: if all_inline && live_read_call.is_some() {
            direct_blocks
        } else {
            Vec::new()
        },
        target_call_index: live_read_call,
    }
}

#[derive(Debug, Clone)]
pub struct InterruptedToolResultItem {
    pub name: String,
    pub call_id: String,
    pub is_error: bool,
    pub summary: String,
}

fn clip_interrupt_summary(text: &str, max_chars: usize) -> String {
    let s = text.trim();
    if s.is_empty() {
        return "(empty)".to_string();
    }
    let chars: Vec<char> = s.chars().collect();
    if chars.len() <= max_chars {
        return s.to_string();
    }
    let head_len = 1.max((max_chars * 6) / 10);
    let tail_len = 1.max(max_chars.saturating_sub(head_len + 24));
    let head: String = chars.iter().take(head_len).collect();
    let tail: String = chars[chars.len().saturating_sub(tail_len)..]
        .iter()
        .collect();
    format!("{head} …[truncated]… {tail}")
}

pub fn format_interrupted_tool_results_summary(items: &[InterruptedToolResultItem]) -> String {
    if items.is_empty() {
        return String::new();
    }
    let mut lines = vec![
        "[Previous tool results before interrupt]".to_string(),
        "The previous turn was cancelled before tool completion updates were recorded. Summary of tool results already returned:".to_string(),
    ];
    let mut used = lines.join("\n").len();
    for item in items {
        let status = if item.is_error { "error" } else { "ok" };
        let id_part = if item.call_id.is_empty() {
            String::new()
        } else {
            format!(" ({})", item.call_id)
        };
        let name = if item.name.is_empty() {
            "tool"
        } else {
            &item.name
        };
        let prefix = format!("- {name}{id_part} [{status}]: ");
        let remaining = INTERRUPT_SUMMARY_TOTAL_MAX
            .saturating_sub(used)
            .saturating_sub(prefix.len() + 1);
        if remaining <= 40 {
            lines.push("- …(additional tool results omitted due to summary budget)".to_string());
            break;
        }
        let body = clip_interrupt_summary(&item.summary, INTERRUPT_SUMMARY_ITEM_MAX.min(remaining));
        let line = format!("{prefix}{body}");
        used += line.len() + 1;
        lines.push(line);
    }
    lines.join("\n")
}

pub fn post_suspend_user_messages(messages: &[Value], from_turn_items: usize) -> Vec<Value> {
    body_messages(messages)
        .into_iter()
        .skip(from_turn_items)
        .filter(|m| {
            if m.get("role").and_then(Value::as_str) != Some("user") {
                return false;
            }
            if let Some(arr) = m.get("content").and_then(Value::as_array)
                && arr
                    .iter()
                    .any(|p| p.get("type").and_then(Value::as_str) == Some("tool_result"))
            {
                return false;
            }
            true
        })
        .collect()
}

pub fn async_tool_args(tool: &Value, args: &Value) -> Value {
    let mut input = args.as_object().cloned().unwrap_or_default();
    let props = tool
        .get("inputSchema")
        .and_then(|s| s.get("properties"))
        .and_then(Value::as_object);
    let name = tool.get("name").and_then(Value::as_str).unwrap_or("");
    let has_prop = |key: &str| props.is_some_and(|p| p.contains_key(key));

    if (name == "Agent" || name == "workflow") && has_prop("run_in_background") {
        input.insert("run_in_background".to_string(), Value::Bool(true));
        return Value::Object(input);
    }
    if name == "Bash" && has_prop("timeout") {
        let timeout = input.get("timeout").and_then(Value::as_f64);
        match timeout {
            Some(t) if t.is_finite() && t > 0.0 => {
                if t > 120_000.0 && has_prop("run_in_background") {
                    input.insert("run_in_background".to_string(), Value::Bool(true));
                    return Value::Object(input);
                }
            }
            _ => {
                input.insert("timeout".to_string(), json!(120_000));
                return Value::Object(input);
            }
        }
    }
    if (name == "bash" || name == "pwsh")
        && has_prop("timeoutMs")
        && input.get("run_in_background").and_then(Value::as_bool) != Some(true)
    {
        let timeout_ms = input.get("timeoutMs").and_then(Value::as_f64);
        if !timeout_ms.is_some_and(|t| t.is_finite() && t > 0.0 && t <= 120_000.0) {
            input.insert("timeoutMs".to_string(), json!(120_000));
            return Value::Object(input);
        }
    }
    if name == "wait_agent"
        && has_prop("timeout_ms")
        && input
            .get("timeout_ms")
            .and_then(Value::as_f64)
            .is_some_and(|t| t.is_finite() && t > 120_000.0)
    {
        input.insert("timeout_ms".to_string(), json!(120_000));
        return Value::Object(input);
    }
    if name == "job_output"
        && has_prop("timeout_ms")
        && input.get("wait").and_then(Value::as_bool) == Some(true)
        && input
            .get("timeout_ms")
            .and_then(Value::as_f64)
            .is_some_and(|t| t.is_finite() && t > 120_000.0)
    {
        input.insert("timeout_ms".to_string(), json!(120_000));
        return Value::Object(input);
    }
    args.clone()
}

fn matches_ascii_tag(src: &str, tag_lower: &str, pos: usize) -> bool {
    let bytes = src.as_bytes();
    let tag_bytes = tag_lower.as_bytes();
    if pos + tag_bytes.len() > bytes.len() {
        return false;
    }
    bytes[pos..pos + tag_bytes.len()]
        .iter()
        .zip(tag_bytes.iter())
        .all(|(&a, &b)| a.to_ascii_lowercase() == b)
}

fn find_reminder_tag(src: &str, tag_lower: &str, from: usize) -> Option<usize> {
    let bytes = src.as_bytes();
    let mut pos = src.get(from..)?.find('<').map(|i| from + i)?;
    while pos < bytes.len() {
        if matches_ascii_tag(src, tag_lower, pos) {
            let quoted = pos > 0
                && bytes[pos - 1] == b'`'
                && bytes.get(pos + tag_lower.len()) == Some(&b'`');
            if quoted {
                let next_from = pos + tag_lower.len();
                pos = src.get(next_from..)?.find('<').map(|i| next_from + i)?;
                continue;
            }
            return Some(pos);
        }
        let next_from = pos + 1;
        pos = src.get(next_from..)?.find('<').map(|i| next_from + i)?;
    }
    None
}

pub fn strip_leading_system_reminders(raw: &str) -> &str {
    const OPEN: &str = "<system-reminder>";
    const CLOSE: &str = "</system-reminder>";
    let mut rest = raw.trim_start();
    while matches_ascii_tag(rest, OPEN, 0) {
        let mut depth = 0usize;
        let mut pos = 0usize;
        let mut matched_end = None;
        while pos < rest.len() {
            let next_open = find_reminder_tag(rest, OPEN, pos);
            let Some(next_close) = find_reminder_tag(rest, CLOSE, pos) else {
                break;
            };
            if let Some(o_pos) = next_open
                && o_pos < next_close
            {
                depth += 1;
                pos = o_pos + OPEN.len();
            } else {
                depth = depth.saturating_sub(1);
                pos = next_close + CLOSE.len();
                if depth == 0 {
                    matched_end = Some(pos);
                    break;
                }
            }
        }
        let Some(end) = matched_end else {
            break;
        };
        rest = rest[end..].trim_start();
    }
    rest
}

fn truncate_chars(s: &str, max_chars: usize) -> &str {
    match s.char_indices().nth(max_chars) {
        Some((idx, _)) => &s[..idx],
        None => s,
    }
}

pub fn leading_paragraphs(raw: &str, max: usize, max_para_chars: usize) -> Vec<String> {
    let src = strip_leading_system_reminders(raw);
    let mut paras = Vec::new();
    let mut head = String::new();
    let mut in_para = false;
    let mut fence: Option<String> = None;

    let flush = |in_para: &mut bool, head: &mut String, paras: &mut Vec<String>| {
        if !*in_para {
            return;
        }
        if !head.is_empty() {
            paras.push(head.to_lowercase());
        }
        head.clear();
        *in_para = false;
    };

    for raw_line in src.split('\n') {
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        let trimmed_start = line.trim_start_matches([' ', '\t', '\r']);
        let is_blank = trimmed_start.is_empty();
        let sample = if is_blank {
            ""
        } else {
            truncate_chars(trimmed_start, max_para_chars)
        };
        let fence_match = if is_blank {
            None
        } else {
            FENCE_HEAD_RE
                .captures(sample)
                .and_then(|c| c.get(1))
                .map(|m| m.as_str().to_string())
        };

        if let Some(cur_fence) = &fence {
            if head.chars().count() < max_para_chars {
                let combined = format!("{head}\n{}", truncate_chars(line, max_para_chars));
                head = combined.chars().take(max_para_chars).collect();
            }
            if let Some(fm) = &fence_match
                && fm.as_bytes()[0] == cur_fence.as_bytes()[0]
                && fm.len() >= cur_fence.len()
            {
                let after_fence = &trimmed_start[fm.len()..];
                if after_fence.trim_matches([' ', '\t', '\r']).is_empty() {
                    fence = None;
                }
            }
        } else if is_blank {
            flush(&mut in_para, &mut head, &mut paras);
            if paras.len() >= max {
                break;
            }
        } else {
            if let Some(fm) = fence_match {
                fence = Some(fm);
            }
            if !in_para {
                in_para = true;
                head = sample.trim_end().to_string();
            } else if head.chars().count() < max_para_chars {
                let combined = format!("{head}\n{}", truncate_chars(line, max_para_chars));
                head = combined.chars().take(max_para_chars).collect();
            }
        }
    }
    if paras.len() < max {
        flush(&mut in_para, &mut head, &mut paras);
    }
    paras.truncate(max);
    paras
}

pub fn ephemeral_kind(body: &Value, headers: &BTreeMap<String, String>) -> Option<&'static str> {
    if let Some(compact_val) = headers.get("x-deepseek-harness-compact") {
        let lower = compact_val.trim().to_ascii_lowercase();
        if !matches!(lower.as_str(), "" | "0" | "false" | "no" | "off") {
            return Some("compaction");
        }
    }
    let messages = body
        .get("messages")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);

    let mut system_heads = Vec::new();
    for m in messages {
        let role = m.get("role").and_then(Value::as_str).unwrap_or("");
        if role == "system" || role == "developer" {
            let txt = tool_text(m.get("content").unwrap_or(&Value::Null));
            system_heads.extend(leading_paragraphs(&txt, 2, 256));
        }
    }

    let last_user_heads = messages
        .iter()
        .rev()
        .find(|m| m.get("role").and_then(Value::as_str) == Some("user"))
        .map(|m| {
            let txt = tool_text(m.get("content").unwrap_or(&Value::Null));
            leading_paragraphs(&txt, 2, 1024)
        })
        .unwrap_or_default();

    let mut candidate_heads = system_heads.clone();
    candidate_heads.extend(last_user_heads.iter().cloned());

    if candidate_heads
        .iter()
        .any(|p| EPHEMERAL_COMPACTION_RE.is_match(p))
    {
        return Some("compaction");
    }
    if candidate_heads
        .iter()
        .any(|p| EPHEMERAL_TITLE_RES.iter().any(|re| re.is_match(p)))
    {
        return Some("session-title");
    }
    if candidate_heads
        .iter()
        .any(|p| EPHEMERAL_SUGGESTION_RES.iter().any(|re| re.is_match(p)))
    {
        return Some("suggestion");
    }
    if candidate_heads.iter().any(|p| {
        EPHEMERAL_SKILL_SUGGESTION_RES
            .iter()
            .any(|re| re.is_match(p))
    }) {
        return Some("skill-suggestion");
    }
    if candidate_heads
        .iter()
        .any(|p| EPHEMERAL_RECAP_RE.is_match(p))
    {
        return Some("session-recap");
    }
    if system_heads
        .iter()
        .any(|p| DSH_AUTO_REVIEW_HEAD_RE.is_match(p))
    {
        return Some("auto-review");
    }

    let qoder_or_dsh_compaction = last_user_heads
        .iter()
        .any(|p| QODER_COMPACTION_HEAD_RE.is_match(p) || DSH_COMPACTION_HEAD_RE.is_match(p))
        || (!last_user_heads.is_empty()
            && QODER_COMPACTION_CRITICAL_RE.is_match(&last_user_heads[0])
            && last_user_heads
                .iter()
                .any(|p| !FENCE_HEAD_RE.is_match(p) && QODER_COMPACTION_BULLET_RE.is_match(p)));
    if qoder_or_dsh_compaction {
        return Some("compaction");
    }
    if last_user_heads
        .iter()
        .any(|p| DSH_TIMELINE_REPORT_HEAD_RE.is_match(p))
    {
        return Some("timeline-report");
    }
    None
}

pub fn pending_conflict_sample(
    headers: &BTreeMap<String, String>,
    body: &Value,
    messages: &[Value],
    session_id: Option<&str>,
    rounds: usize,
    pending_tool_names: &[String],
    request_turn_items: usize,
    dialogue_count: usize,
) -> Map<String, Value> {
    let tail: Vec<Value> = body_messages(messages)
        .into_iter()
        .skip(request_turn_items)
        .collect();
    let tail_roles: Vec<String> = tail
        .iter()
        .rev()
        .take(6)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .map(|m| {
            m.get("role")
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .to_string()
        })
        .collect();
    let unmatched_tools = tail
        .iter()
        .filter(|m| m.get("role").and_then(Value::as_str) == Some("tool"))
        .count();
    let last_tail_user = tail
        .iter()
        .rev()
        .find(|m| m.get("role").and_then(Value::as_str) == Some("user"));
    let last_user_raw = last_tail_user
        .map(|m| tool_text(m.get("content").unwrap_or(&Value::Null)))
        .unwrap_or_default();
    let last_user_heads: Vec<String> = if last_tail_user.is_some() {
        leading_paragraphs(&last_user_raw, 2, 240)
            .into_iter()
            .map(|p| cap_json_string(&clean_single_line(&p), 200))
            .filter(|s| !s.is_empty())
            .collect()
    } else {
        Vec::new()
    };
    let last_user_raw_head = if last_user_heads.is_empty() && !last_user_raw.trim().is_empty() {
        Some(cap_json_string(&clean_single_line(&last_user_raw), 160))
    } else {
        None
    };

    let last_tail = tail.last();
    let tail_raw = if last_tail_user.is_none() {
        last_tail
            .map(|m| tool_text(m.get("content").unwrap_or(&Value::Null)))
            .unwrap_or_default()
    } else {
        String::new()
    };
    let tail_head =
        (!tail_raw.trim().is_empty()).then(|| cap_json_string(&clean_single_line(&tail_raw), 160));
    let tail_assistant_tools: Option<Vec<String>> = last_tail.and_then(|m| {
        if m.get("role").and_then(Value::as_str) != Some("assistant") {
            return None;
        }
        let arr = m.get("tool_calls")?.as_array()?;
        if arr.is_empty() {
            return None;
        }
        Some(
            arr.iter()
                .take(6)
                .map(|c| {
                    c.get("function")
                        .and_then(|f| f.get("name"))
                        .or_else(|| c.get("name"))
                        .and_then(Value::as_str)
                        .unwrap_or("?")
                        .to_string()
                })
                .collect(),
        )
    });

    let mut sys_seen = HashSet::new();
    let mut system_heads = Vec::new();
    for msg in messages {
        let role = msg.get("role").and_then(Value::as_str).unwrap_or("");
        if role != "system" && role != "developer" {
            continue;
        }
        let raw = tool_text(msg.get("content").unwrap_or(&Value::Null));
        if let Some(h) = leading_paragraphs(&raw, 1, 200).first() {
            let line = cap_json_string(&clean_single_line(h), 160);
            if !line.is_empty() && sys_seen.insert(line.clone()) {
                system_heads.push(line);
                if system_heads.len() >= 3 {
                    break;
                }
            }
        }
    }

    let mut x_headers = Map::new();
    for (k, v) in headers {
        if !k.starts_with("x-") || SENSITIVE_X_HEADER_RE.is_match(k) {
            continue;
        }
        x_headers.insert(k.clone(), json!(cap_json_string(&clean_single_line(v), 64)));
        if x_headers.len() >= 8 {
            break;
        }
    }

    let mut out = Map::new();
    if let Some(sid) = session_id {
        out.insert("session".into(), json!(sid));
    }
    out.insert("round".into(), json!(rounds));
    out.insert("pending_tools".into(), json!(pending_tool_names));
    out.insert(
        "tools".into(),
        json!(
            body.get("tools")
                .and_then(Value::as_array)
                .map_or(0, Vec::len)
        ),
    );
    if let Some(tc) = body.get("tool_choice") {
        let tc_str = tc.as_str().map(ToOwned::to_owned).unwrap_or_else(|| {
            tc.get("type")
                .and_then(Value::as_str)
                .unwrap_or("object")
                .to_string()
        });
        out.insert("tool_choice".into(), json!(tc_str));
    }
    out.insert(
        "stream".into(),
        json!(body.get("stream").and_then(Value::as_bool) == Some(true)),
    );
    out.insert("suspended_items".into(), json!(request_turn_items));
    out.insert("turn_items".into(), json!(dialogue_count));
    out.insert("tail_roles".into(), json!(tail_roles));
    if unmatched_tools > 0 {
        out.insert("unmatched_tools".into(), json!(unmatched_tools));
    }
    if let Some(tat) = tail_assistant_tools {
        out.insert("tail_assistant_tools".into(), json!(tat));
    }
    if !last_user_heads.is_empty() {
        out.insert("last_user_heads".into(), json!(last_user_heads));
    }
    if let Some(lurh) = last_user_raw_head {
        out.insert("last_user_raw_head".into(), json!(lurh));
    }
    if let Some(th) = tail_head {
        out.insert("tail_head".into(), json!(th));
    }
    if !system_heads.is_empty() {
        out.insert("system_heads".into(), json!(system_heads));
    }
    if !x_headers.is_empty() {
        out.insert("x_headers".into(), Value::Object(x_headers));
    }
    out
}
