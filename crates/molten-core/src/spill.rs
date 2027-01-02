use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::LazyLock;
use std::time::UNIX_EPOCH;

use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::store::write_bytes_atomic_0600;

pub const SPILL_INLINE_MAX_BYTES: usize = 8192;
pub const SPILL_READ_INLINE_MAX_BYTES: usize = 32_768;
pub const PREVIEW_BYTES: usize = 1200;
const MAX_DIAGNOSTIC_SCAN_BYTES: u64 = 4 * 1024 * 1024;

static FILE_READ_TOOLS_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)^(?:Read|Read_File|ReadFile|View_File|ViewFile)$")
        .expect("valid file read tools regex")
});

static DIAGNOSTIC_LINE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:\berror(?:\[E\d+\])?:|\bFAIL(?:ED|URE)?\b|\bAssertionError\b|\b(?:Type|Reference|Syntax|Range|Runtime)Error:|\bpanic:|\bTraceback \(most recent call last\)|\bfatal:|[\u{2715}\u{2716}]\s)")
        .expect("valid diagnostic regex")
});
static NON_BG_TOOLS_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)^(?:Read|Read_Image|Grep|Glob|Edit|Write|Str_Replace_Editor|Apply_Patch|NotebookEdit|WebFetch|Web_Fetch|WebSearch|Web_Search)$")
        .expect("valid non bg regex")
});
static BG_PRECHECK_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)^\s*(?:Command running in background with ID:|Async agent launched successfully\.(?:\r?\n|\s*$))")
        .expect("valid bg precheck regex")
});
static BASH_BG_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)^Command running in background with ID:\s*([^\s.]+)\.?\s*Output is being written to:\s*([^\r\n]+?)(?:(?:\s+|\r?\n)You will be notified when it completes\.?)?$")
        .expect("valid bash bg regex")
});
static AGENT_BG_HEAD_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)^Async agent launched successfully\.(?:\r?\n|$)")
        .expect("valid agent bg head regex")
});
static AGENT_ID_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?im)^agentId:\s*([^\s(\r\n]+)").expect("valid agent id regex"));
static AGENT_OUT_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?im)^output_file:\s*([^\r\n]+)").expect("valid agent out regex")
});
static SPILL_FILE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)^spill-[0-9a-f]+\.txt$").expect("valid spill file regex"));

fn sha256_hex(text: &str) -> String {
    let mut h = Sha256::new();
    h.update(text.as_bytes());
    hex::encode(h.finalize())
}

pub fn utf8_safe_prefix_bytes(buf: &[u8], max_bytes: usize) -> String {
    if max_bytes == 0 || buf.is_empty() {
        return String::new();
    }
    if buf.len() <= max_bytes {
        return String::from_utf8_lossy(buf).into_owned();
    }
    let mut end = max_bytes;
    let mut back = 0;
    while end > 0 && back < 3 && (buf[end] & 0xc0) == 0x80 {
        end -= 1;
        back += 1;
    }
    String::from_utf8_lossy(&buf[..end]).into_owned()
}

pub fn utf8_safe_suffix_bytes(buf: &[u8], max_bytes: usize) -> String {
    if max_bytes == 0 || buf.is_empty() {
        return String::new();
    }
    if buf.len() <= max_bytes {
        return String::from_utf8_lossy(buf).into_owned();
    }
    let mut start = buf.len() - max_bytes;
    let mut fwd = 0;
    while start < buf.len() && fwd < 3 && (buf[start] & 0xc0) == 0x80 {
        start += 1;
        fwd += 1;
    }
    String::from_utf8_lossy(&buf[start..]).into_owned()
}

pub fn cap_json_string(s: &str, max_json_bytes: usize) -> String {
    if max_json_bytes <= 2 {
        return String::new();
    }
    if serde_json::to_string(s)
        .map(|j| j.len() <= max_json_bytes)
        .unwrap_or(false)
    {
        return s.to_string();
    }
    let bytes = s.as_bytes();
    let mut lo = 0usize;
    let mut hi = bytes.len().min(max_json_bytes);
    let mut best = String::new();
    while lo <= hi {
        let mid = (lo + hi) / 2;
        let cand = utf8_safe_prefix_bytes(bytes, mid);
        let len = serde_json::to_string(&cand)
            .map(|j| j.len())
            .unwrap_or(usize::MAX);
        if len <= max_json_bytes {
            best = cand;
            lo = mid + 1;
        } else {
            if mid == 0 {
                break;
            }
            hi = mid - 1;
        }
    }
    best
}

pub fn fit_json_budget<F>(build_obj: F, head_str: &str, tail_str: &str, max_bytes: usize) -> String
where
    F: Fn(&str, &str) -> Value,
{
    let h_buf = head_str.as_bytes();
    let t_buf = tail_str.as_bytes();
    let mut h_max = h_buf.len().min(PREVIEW_BYTES);
    let mut t_max = t_buf.len().min(PREVIEW_BYTES);
    for _ in 0..12 {
        let h = utf8_safe_prefix_bytes(h_buf, h_max);
        let t = utf8_safe_suffix_bytes(t_buf, t_max);
        if let Ok(json_str) = serde_json::to_string(&build_obj(&h, &t))
            && json_str.len() <= max_bytes
        {
            return json_str;
        }
        h_max = (h_max * 6) / 10;
        t_max = (t_max * 6) / 10;
    }

    let base_obj = build_obj("", "");
    if let Ok(fallback) = serde_json::to_string(&base_obj)
        && fallback.len() <= max_bytes
    {
        return fallback;
    }

    if let Value::Object(mut shrunk) = base_obj.clone() {
        if let Some(Value::Array(mut diag)) = shrunk.remove("diagnostics") {
            while !diag.is_empty() {
                let mut trial = shrunk.clone();
                trial.insert("diagnostics".to_string(), Value::Array(diag.clone()));
                if let Ok(s) = serde_json::to_string(&Value::Object(trial))
                    && s.len() <= max_bytes
                {
                    return s;
                }
                diag.pop();
            }
            if let Ok(s) = serde_json::to_string(&Value::Object(shrunk.clone()))
                && s.len() <= max_bytes
            {
                return s;
            }
        }
        let keys: Vec<String> = shrunk.keys().cloned().collect();
        for k in keys {
            if let Some(Value::String(val)) = shrunk.get(&k)
                && serde_json::to_string(val).map(|j| j.len()).unwrap_or(0) > 256
            {
                shrunk.insert(k, Value::String(cap_json_string(val, 256)));
            }
        }
        if let Ok(s) = serde_json::to_string(&Value::Object(shrunk))
            && s.len() <= max_bytes
        {
            return s;
        }
    }
    let status = base_obj
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("error");
    json!({ "status": status, "truncated": true }).to_string()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpillLineRanges {
    pub total_lines: usize,
    pub head_lines: [usize; 2],
    pub tail_lines: [usize; 2],
    pub omitted_lines: Option<[usize; 2]>,
}

fn count_newlines(s: &str) -> usize {
    s.as_bytes().iter().filter(|&&b| b == b'\n').count()
}

pub fn inspect_spill_line_ranges(text: &str, head: &str, tail: &str) -> SpillLineRanges {
    if text.is_empty() {
        return SpillLineRanges {
            total_lines: 0,
            head_lines: [0, 0],
            tail_lines: [0, 0],
            omitted_lines: None,
        };
    }
    let total_lines = count_newlines(text) + usize::from(!text.ends_with('\n'));
    let head_newlines = count_newlines(head);
    let head_full = head == text || head.ends_with('\n');
    let head_end_line = if head.is_empty() {
        0
    } else {
        total_lines.min(head_newlines + usize::from(!head.ends_with('\n')))
    };
    let head_complete_lines = if head.is_empty() {
        0
    } else if head_full {
        head_end_line
    } else {
        head_newlines
    };

    let tail_newlines = count_newlines(tail);
    let tail_covered = if tail.is_empty() {
        0
    } else {
        tail_newlines + usize::from(!tail.ends_with('\n'))
    };
    let tail_start_line = if tail.is_empty() {
        total_lines + 1
    } else {
        1.max(total_lines.saturating_sub(tail_covered) + 1)
    };
    let tail_starts_at_boundary = tail == text
        || (!tail.is_empty()
            && text.len() > tail.len()
            && text.as_bytes()[text.len() - tail.len() - 1] == b'\n');
    let tail_complete_lines = if tail.is_empty() {
        0
    } else if tail_starts_at_boundary {
        tail_covered
    } else {
        tail_covered.saturating_sub(1)
    };
    let tail_complete_start_line = total_lines.saturating_sub(tail_complete_lines) + 1;

    let omitted_start = head_complete_lines + 1;
    let omitted_end = tail_complete_start_line.saturating_sub(1);
    SpillLineRanges {
        total_lines,
        head_lines: [usize::from(!head.is_empty()), head_end_line],
        tail_lines: [
            if tail.is_empty() { 0 } else { tail_start_line },
            if tail.is_empty() { 0 } else { total_lines },
        ],
        omitted_lines: (omitted_start <= omitted_end).then_some([omitted_start, omitted_end]),
    }
}

pub fn extract_middle_diagnostics(
    text: &str,
    omitted_range: [usize; 2],
    max_items: usize,
    max_line_chars: usize,
) -> Vec<String> {
    let start_line = omitted_range[0].max(1);
    let end_line = omitted_range[1];
    if text.is_empty() || start_line > end_line || max_items == 0 {
        return Vec::new();
    }
    let char_cap = if max_line_chars == 0 {
        220
    } else {
        max_line_chars
    };
    let mut hits = Vec::new();
    let mut seen = HashSet::new();

    for (idx, raw_line) in text.split('\n').enumerate() {
        let line_no = idx + 1;
        if line_no > end_line || hits.len() >= max_items {
            break;
        }
        if line_no < start_line {
            continue;
        }
        let trimmed = raw_line.trim_end_matches('\r').trim();
        if trimmed.is_empty() {
            continue;
        }
        let probe_end = trimmed
            .char_indices()
            .nth(1024)
            .map(|(i, _)| i)
            .unwrap_or(trimmed.len());
        let probe = &trimmed[..probe_end];
        if DIAGNOSTIC_LINE_RE.is_match(probe) {
            let norm = trimmed
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ")
                .to_lowercase();
            if seen.insert(norm) {
                let prefix = format!("L{line_no}: ");
                let max_snippet = char_cap.saturating_sub(prefix.chars().count());
                let snippet: String = trimmed.chars().take(max_snippet).collect();
                hits.push(format!("{prefix}{snippet}"));
            }
        }
    }
    hits
}

pub fn is_non_background_tool(tool_name: &str) -> bool {
    NON_BG_TOOLS_RE.is_match(tool_name.trim())
}

pub fn inline_max_bytes_for_tool(tool_name: &str) -> usize {
    if FILE_READ_TOOLS_RE.is_match(tool_name.trim()) {
        SPILL_READ_INLINE_MAX_BYTES
    } else {
        SPILL_INLINE_MAX_BYTES
    }
}

fn strip_trailing_system_reminders(src: &str) -> String {
    const OPEN: &str = "<system-reminder>";
    const CLOSE: &str = "</system-reminder>";
    let trimmed = src.trim_end();
    if trimmed.len() < OPEN.len() + CLOSE.len() {
        return trimmed.trim().to_string();
    }
    let lower = trimmed.to_ascii_lowercase();
    if !lower.ends_with(CLOSE) {
        return trimmed.trim().to_string();
    }
    let mut next_open = lower.find(OPEN);
    let Some(first_open) = next_open else {
        return trimmed.trim().to_string();
    };
    let mut next_close = lower[first_open + OPEN.len()..]
        .find(CLOSE)
        .map(|i| first_open + OPEN.len() + i);
    let mut open_stack = Vec::new();
    let mut spans: Vec<(usize, usize)> = Vec::new();
    while let Some(c_pos) = next_close {
        if let Some(o_pos) = next_open
            && o_pos < c_pos
        {
            open_stack.push(o_pos);
            let after = o_pos + OPEN.len();
            next_open = lower[after..].find(OPEN).map(|i| after + i);
            if c_pos < after {
                next_close = lower[after..].find(CLOSE).map(|i| after + i);
            }
        } else {
            let close_end = c_pos + CLOSE.len();
            if let Some(start) = open_stack.pop() {
                while spans.last().is_some_and(|&(s, _)| s > start) {
                    spans.pop();
                }
                spans.push((start, close_end));
            }
            next_close = lower[close_end..].find(CLOSE).map(|i| close_end + i);
            if let Some(o_pos) = next_open
                && o_pos < close_end
            {
                next_open = lower[close_end..].find(OPEN).map(|i| close_end + i);
            }
        }
    }
    let mut cut = trimmed.len();
    for &(s, e) in spans.iter().rev() {
        if e != cut {
            break;
        }
        cut = trimmed[..s].trim_end().len();
    }
    trimmed[..cut].trim().to_string()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackgroundHandle {
    pub kind: String,
    pub task_id: String,
    pub agent_id: Option<String>,
    pub output_file: Option<String>,
}

pub fn parse_background_handle(text: &str) -> Option<BackgroundHandle> {
    if text.len() > 1_048_576 || !BG_PRECHECK_RE.is_match(text) {
        return None;
    }
    let cleaned = strip_trailing_system_reminders(text);
    if cleaned.is_empty() || cleaned.len() > 32_768 {
        return None;
    }
    if let Some(caps) = BASH_BG_RE.captures(&cleaned) {
        let task_id = caps.get(1)?.as_str().trim().to_string();
        let output_file = caps.get(2)?.as_str().trim().to_string();
        if !task_id.is_empty() && !output_file.is_empty() {
            return Some(BackgroundHandle {
                kind: "bash".to_string(),
                task_id,
                agent_id: None,
                output_file: Some(output_file),
            });
        }
    }
    if AGENT_BG_HEAD_RE.is_match(&cleaned) {
        let non_empty_lines = cleaned
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .count();
        if non_empty_lines <= 12 {
            let agent_id = AGENT_ID_RE
                .captures(&cleaned)
                .and_then(|c| c.get(1))
                .map(|m| m.as_str().trim().to_string())
                .filter(|s| !s.is_empty());
            let output_file = AGENT_OUT_RE
                .captures(&cleaned)
                .and_then(|c| c.get(1))
                .map(|m| m.as_str().trim().to_string())
                .filter(|s| !s.is_empty());
            if output_file.is_some() || agent_id.is_some() {
                let base = output_file
                    .as_deref()
                    .and_then(|p| Path::new(p).file_name())
                    .and_then(|s| s.to_str())
                    .map(|name| {
                        name.strip_suffix(".output")
                            .or_else(|| name.strip_suffix(".OUTPUT"))
                            .unwrap_or(name)
                            .to_string()
                    })
                    .filter(|s| !s.is_empty());
                let task_id = base.or_else(|| agent_id.clone())?;
                return Some(BackgroundHandle {
                    kind: "agent".to_string(),
                    task_id,
                    agent_id,
                    output_file,
                });
            }
        }
    }
    None
}

#[derive(Debug, Clone)]
pub struct FileSpillInspection {
    pub exists: bool,
    pub output_file: String,
    pub output_ready: bool,
    pub output_file_missing: bool,
    pub error: Option<String>,
    pub bytes: u64,
    pub head: String,
    pub tail: String,
    pub total_lines: Option<usize>,
    pub omitted_lines: Option<[usize; 2]>,
    pub diagnostics: Vec<String>,
}

pub fn spill_from_file(
    output_file: &str,
    require_exists: bool,
    preview_bytes: usize,
) -> FileSpillInspection {
    let target = output_file.trim().to_string();
    let missing = || FileSpillInspection {
        exists: false,
        output_file: target.clone(),
        output_ready: false,
        output_file_missing: true,
        error: require_exists.then(|| "output_file_missing".to_string()),
        bytes: 0,
        head: String::new(),
        tail: String::new(),
        total_lines: None,
        omitted_lines: None,
        diagnostics: Vec::new(),
    };
    if target.is_empty() {
        return missing();
    }
    let Ok(mut f) = File::open(&target) else {
        return missing();
    };
    let Ok(meta) = f.metadata() else {
        return missing();
    };
    if !meta.is_file() {
        return missing();
    }
    let bytes = meta.len();
    let head_read_len = (bytes as usize).min(preview_bytes + 4);
    let mut head_buf = vec![0u8; head_read_len];
    if head_read_len > 0 && f.read_exact(&mut head_buf).is_err() {
        return missing();
    }
    let head = utf8_safe_prefix_bytes(&head_buf, preview_bytes);
    let tail = if (bytes as usize) > preview_bytes {
        let tail_read_len = (bytes as usize).min(preview_bytes + 4);
        let mut tail_buf = vec![0u8; tail_read_len];
        let start_pos = bytes.saturating_sub(tail_read_len as u64);
        if f.seek(SeekFrom::Start(start_pos)).is_err() || f.read_exact(&mut tail_buf).is_err() {
            head.clone()
        } else {
            utf8_safe_suffix_bytes(&tail_buf, preview_bytes)
        }
    } else {
        head.clone()
    };

    let mut total_lines = None;
    let mut omitted_lines = None;
    let mut diagnostics = Vec::new();
    if bytes == 0 {
        total_lines = Some(0);
    } else if bytes <= MAX_DIAGNOSTIC_SCAN_BYTES && f.seek(SeekFrom::Start(0)).is_ok() {
        let mut full_buf = Vec::with_capacity(bytes as usize);
        if f.read_to_end(&mut full_buf).is_ok() {
            let full_text = String::from_utf8_lossy(&full_buf);
            let ranges = inspect_spill_line_ranges(&full_text, &head, &tail);
            if let Some(omitted) = ranges.omitted_lines {
                diagnostics = extract_middle_diagnostics(&full_text, omitted, 12, 220);
            }
            total_lines = Some(ranges.total_lines);
            omitted_lines = ranges.omitted_lines;
        }
    }

    FileSpillInspection {
        exists: true,
        output_file: target,
        output_ready: true,
        output_file_missing: false,
        error: None,
        bytes,
        head,
        tail,
        total_lines,
        omitted_lines,
        diagnostics,
    }
}

#[derive(Debug, Clone)]
pub struct FormattedToolOutput {
    pub text: String,
    pub background: Option<BackgroundHandle>,
    pub spilled: bool,
    pub spill_bytes: usize,
}

pub fn format_tool_output(
    raw_text: &str,
    dir: &Path,
    tool_name: &str,
    is_error: bool,
) -> FormattedToolOutput {
    format_tool_output_with_inline_cap(raw_text, dir, tool_name, is_error, None)
}

pub fn format_tool_output_with_inline_cap(
    raw_text: &str,
    dir: &Path,
    tool_name: &str,
    is_error: bool,
    max_inline_bytes: Option<usize>,
) -> FormattedToolOutput {
    let receipt_budget = max_inline_bytes.map_or(SPILL_INLINE_MAX_BYTES, |cap| {
        cap.clamp(256, SPILL_INLINE_MAX_BYTES)
    });
    let bg = if !is_error && !is_non_background_tool(tool_name) {
        parse_background_handle(raw_text)
    } else {
        None
    };

    if let Some(bg_handle) = bg {
        let out_file = bg_handle.output_file.as_deref().unwrap_or("");
        let info = spill_from_file(out_file, false, PREVIEW_BYTES);
        let hint = format!(
            "Call local_mcp.task_result with task_id=\"{}\" to inspect status, or use Read with offset/limit on output_file.",
            bg_handle.task_id
        );
        let json_str = if info.exists {
            fit_json_budget(
                |h, t| {
                    let mut m = Map::new();
                    m.insert("status".into(), json!("running"));
                    m.insert("kind".into(), json!(bg_handle.kind));
                    m.insert("task_id".into(), json!(bg_handle.task_id));
                    if let Some(aid) = &bg_handle.agent_id {
                        m.insert("agent_id".into(), json!(aid));
                    }
                    m.insert("output_file".into(), json!(bg_handle.output_file));
                    m.insert("output_ready".into(), json!(true));
                    m.insert("output_file_missing".into(), json!(false));
                    m.insert("bytes".into(), json!(info.bytes));
                    if let Some(tl) = info.total_lines {
                        m.insert("total_lines".into(), json!(tl));
                    }
                    if let Some(om) = info.omitted_lines {
                        m.insert("omitted_lines".into(), json!(om));
                    }
                    if !info.diagnostics.is_empty() {
                        m.insert("diagnostics".into(), json!(info.diagnostics));
                    }
                    m.insert("head".into(), json!(h));
                    m.insert("tail".into(), json!(t));
                    m.insert("hint".into(), json!(hint));
                    Value::Object(m)
                },
                &info.head,
                &info.tail,
                receipt_budget,
            )
        } else {
            fit_json_budget(
                |_, _| {
                    let mut m = Map::new();
                    m.insert("status".into(), json!("running"));
                    m.insert("kind".into(), json!(bg_handle.kind));
                    m.insert("task_id".into(), json!(bg_handle.task_id));
                    if let Some(aid) = &bg_handle.agent_id {
                        m.insert("agent_id".into(), json!(aid));
                    }
                    m.insert("output_file".into(), json!(bg_handle.output_file));
                    m.insert("output_ready".into(), json!(false));
                    m.insert("output_file_missing".into(), json!(true));
                    m.insert("hint".into(), json!(hint));
                    Value::Object(m)
                },
                "",
                "",
                receipt_budget,
            )
        };
        return FormattedToolOutput {
            text: json_str,
            background: Some(bg_handle),
            spilled: false,
            spill_bytes: 0,
        };
    }

    let inline_max_bytes = max_inline_bytes.map_or_else(
        || inline_max_bytes_for_tool(tool_name),
        |cap| inline_max_bytes_for_tool(tool_name).min(cap),
    );
    let bytes = raw_text.as_bytes();
    if bytes.len() <= inline_max_bytes {
        return FormattedToolOutput {
            text: raw_text.to_string(),
            background: None,
            spilled: false,
            spill_bytes: 0,
        };
    }

    let hash = &sha256_hex(raw_text)[..24];
    let file_name = format!("spill-{hash}.txt");
    let spill_dir = dir.join("spill");
    let output_file = spill_dir.join(file_name);
    let output_file_str = output_file.to_string_lossy().to_string();
    let raw_head = utf8_safe_prefix_bytes(bytes, PREVIEW_BYTES);
    let raw_tail = utf8_safe_suffix_bytes(bytes, PREVIEW_BYTES);
    let raw_ranges = inspect_spill_line_ranges(raw_text, &raw_head, &raw_tail);
    let diagnostics = raw_ranges
        .omitted_lines
        .map(|om| extract_middle_diagnostics(raw_text, om, 12, 220))
        .unwrap_or_default();
    let hint = format!(
        "Output exceeded {inline_max_bytes} bytes and was saved to output_file. Use Read with offset/limit on output_file to inspect sections."
    );

    match write_bytes_atomic_0600(&output_file, bytes) {
        Ok(()) => {
            let json_str = fit_json_budget(
                |h, t| {
                    let ranges = if h.len() == raw_head.len() && t.len() == raw_tail.len() {
                        raw_ranges.clone()
                    } else {
                        inspect_spill_line_ranges(raw_text, h, t)
                    };
                    let mut m = Map::new();
                    m.insert("status".into(), json!("spilled"));
                    m.insert("output_file".into(), json!(output_file_str));
                    m.insert("bytes".into(), json!(bytes.len()));
                    m.insert("total_lines".into(), json!(ranges.total_lines));
                    if let Some(om) = ranges.omitted_lines {
                        m.insert("omitted_lines".into(), json!(om));
                    }
                    if !diagnostics.is_empty() {
                        m.insert("diagnostics".into(), json!(diagnostics));
                    }
                    m.insert("head".into(), json!(h));
                    m.insert("tail".into(), json!(t));
                    m.insert("hint".into(), json!(hint));
                    Value::Object(m)
                },
                &raw_head,
                &raw_tail,
                receipt_budget,
            );
            FormattedToolOutput {
                text: json_str,
                background: None,
                spilled: true,
                spill_bytes: bytes.len(),
            }
        }
        Err(err) => {
            let err_msg: String = err.to_string().chars().take(200).collect();
            let json_str = fit_json_budget(
                |h, t| {
                    json!({
                        "status": "spill_write_failed",
                        "bytes": bytes.len(),
                        "head": h,
                        "tail": t,
                        "error": err_msg,
                    })
                },
                &raw_head,
                &raw_tail,
                receipt_budget,
            );
            FormattedToolOutput {
                text: json_str,
                background: None,
                spilled: false,
                spill_bytes: 0,
            }
        }
    }
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct SpillCleanupStats {
    pub removed: usize,
    pub bytes: u64,
    pub kept: usize,
    pub kept_bytes: u64,
}

pub fn cleanup_spill_files(
    dir: &Path,
    max_age_ms: Option<u64>,
    max_files: Option<usize>,
    max_bytes: Option<u64>,
    now: i64,
) -> SpillCleanupStats {
    let mut out = SpillCleanupStats::default();
    let spill_dir = dir.join("spill");
    let Ok(entries) = fs::read_dir(&spill_dir) else {
        return out;
    };

    #[derive(Clone)]
    struct Item {
        path: std::path::PathBuf,
        size: u64,
        mtime_ms: i64,
    }

    let mut items = Vec::new();
    for ent in entries.flatten() {
        let Ok(ft) = ent.file_type() else {
            continue;
        };
        if !ft.is_file() {
            continue;
        }
        let name = ent.file_name().to_string_lossy().to_string();
        if !SPILL_FILE_RE.is_match(&name) {
            continue;
        }
        let p = ent.path();
        let Ok(meta) = fs::symlink_metadata(&p) else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        let mtime_ms = meta
            .modified()
            .ok()
            .and_then(|m| m.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        items.push(Item {
            path: p,
            size: meta.len(),
            mtime_ms,
        });
    }

    let mut kept = Vec::new();
    for item in items {
        if let Some(ttl) = max_age_ms
            && (ttl == 0 || now.saturating_sub(item.mtime_ms) >= ttl as i64)
            && fs::remove_file(&item.path).is_ok()
        {
            out.removed += 1;
            out.bytes += item.size;
            continue;
        }
        kept.push(item);
    }

    let mut total_bytes: u64 = kept.iter().map(|x| x.size).sum();
    let over_files = |len: usize| max_files.is_some_and(|cap| len > cap);
    let over_bytes = |b: u64| max_bytes.is_some_and(|cap| b > cap);

    if over_files(kept.len()) || over_bytes(total_bytes) {
        kept.sort_by(|a, b| {
            a.mtime_ms
                .cmp(&b.mtime_ms)
                .then_with(|| a.path.cmp(&b.path))
        });
        let mut idx = 0;
        while idx < kept.len() && (over_files(kept.len() - idx) || over_bytes(total_bytes)) {
            let victim = &kept[idx];
            if fs::remove_file(&victim.path).is_ok() {
                out.removed += 1;
                out.bytes += victim.size;
                total_bytes = total_bytes.saturating_sub(victim.size);
            }
            idx += 1;
        }
        kept.drain(0..idx);
    }

    out.kept = kept.len();
    out.kept_bytes = total_bytes;
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wo_01_9_read_without_inline_cap_preserves_32k_threshold() {
        let tmp = tempfile::tempdir().expect("tempdir");

        let read_20k = "pub fn a() -> usize { 1 }\n".repeat(800);
        assert!(read_20k.len() > SPILL_INLINE_MAX_BYTES);
        assert!(read_20k.len() <= SPILL_READ_INLINE_MAX_BYTES);
        let inlined =
            format_tool_output_with_inline_cap(&read_20k, tmp.path(), "Read", false, None);
        assert!(!inlined.spilled);
        assert_eq!(inlined.spill_bytes, 0);
        assert_eq!(inlined.text, read_20k);

        let read_36k = "pub fn b() -> usize { 2 }\n".repeat(1450);
        assert!(read_36k.len() > SPILL_READ_INLINE_MAX_BYTES);
        let spilled =
            format_tool_output_with_inline_cap(&read_36k, tmp.path(), "Read", false, None);
        assert!(spilled.spilled);
        assert_eq!(spilled.spill_bytes, read_36k.len());
        assert!(spilled.text.len() <= SPILL_INLINE_MAX_BYTES);
        let receipt: Value = serde_json::from_str(&spilled.text).expect("valid spill json");
        assert_eq!(receipt["status"], "spilled");
        assert!(
            receipt["hint"]
                .as_str()
                .unwrap_or("")
                .contains(&SPILL_READ_INLINE_MAX_BYTES.to_string())
        );
        let out_path = receipt["output_file"].as_str().expect("output_file");
        assert_eq!(fs::read_to_string(out_path).expect("read spill"), read_36k);
    }

    #[test]
    fn wo_01_9_read_with_compact_cap_inlines_small_and_spills_medium() {
        let tmp = tempfile::tempdir().expect("tempdir");

        let read_4k = "let x = 42;\n".repeat(341);
        assert!(read_4k.len() <= 7000);
        let inlined =
            format_tool_output_with_inline_cap(&read_4k, tmp.path(), "Read", false, Some(7000));
        assert!(!inlined.spilled);
        assert_eq!(inlined.spill_bytes, 0);
        assert_eq!(inlined.text, read_4k);

        let read_16k = "let y = 99;\n".repeat(1400);
        assert!(read_16k.len() > 7000);
        assert!(read_16k.len() <= SPILL_READ_INLINE_MAX_BYTES);
        let spilled =
            format_tool_output_with_inline_cap(&read_16k, tmp.path(), "Read", false, Some(7000));
        assert!(spilled.spilled);
        assert_eq!(spilled.spill_bytes, read_16k.len());
        assert!(spilled.text.len() <= 7000);
        let receipt: Value = serde_json::from_str(&spilled.text).expect("valid spill json");
        assert_eq!(receipt["status"], "spilled");
        assert!(receipt.get("head").is_some());
        assert!(receipt.get("tail").is_some());
        assert!(receipt["hint"].as_str().unwrap_or("").contains("7000"));
        let out_path = receipt["output_file"].as_str().expect("output_file");
        assert_eq!(fs::read_to_string(out_path).expect("read spill"), read_16k);
    }

    #[test]
    fn wo_01_9_bash_large_output_respects_tight_cap() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let bash_out = (1..=320)
            .map(|i| {
                format!(
                    "line {i}: error[E0308]: mismatched types in compiler diagnostic payload for cap verification"
                )
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(bash_out.len() > 16_384);

        let spilled =
            format_tool_output_with_inline_cap(&bash_out, tmp.path(), "Bash", false, Some(4000));
        assert!(spilled.spilled);
        assert_eq!(spilled.spill_bytes, bash_out.len());
        assert!(spilled.text.len() <= 4000);
        let receipt: Value = serde_json::from_str(&spilled.text).expect("valid spill json");
        assert_eq!(receipt["status"], "spilled");
        assert!(receipt.get("head").is_some());
        assert!(receipt.get("tail").is_some());
        assert!(receipt["hint"].as_str().unwrap_or("").contains("4000"));
        let out_path = receipt["output_file"].as_str().expect("output_file");
        assert_eq!(fs::read_to_string(out_path).expect("read spill"), bash_out);
    }

    #[test]
    fn wo_01_9_background_handle_respects_tight_cap() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let out_path = tmp.path().join("bg-out.log");
        let content = (1..=260)
            .map(|i| {
                format!("step {i}: error: simulated diagnostic line in background task output log")
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(content.len() > 16_384);
        fs::write(&out_path, &content).expect("write bg output");

        let raw_ready = format!(
            "Command running in background with ID: task-wo019. Output is being written to: {}\nYou will be notified when it completes.",
            out_path.display()
        );
        let ready =
            format_tool_output_with_inline_cap(&raw_ready, tmp.path(), "Bash", false, Some(2048));
        assert!(ready.background.is_some());
        assert!(!ready.spilled);
        assert!(ready.text.len() <= 2048);
        let ready_json: Value = serde_json::from_str(&ready.text).expect("valid bg json");
        assert_eq!(ready_json["status"], "running");
        assert_eq!(ready_json["task_id"], "task-wo019");
        assert_eq!(ready_json["output_ready"], true);

        let missing_path = tmp.path().join("missing.log");
        let raw_missing = format!(
            "Command running in background with ID: task-miss019. Output is being written to: {}\nYou will be notified when it completes.",
            missing_path.display()
        );
        let missing =
            format_tool_output_with_inline_cap(&raw_missing, tmp.path(), "Bash", false, Some(2048));
        assert!(missing.background.is_some());
        assert!(!missing.spilled);
        assert!(missing.text.len() <= 2048);
        let missing_json: Value = serde_json::from_str(&missing.text).expect("valid bg json");
        assert_eq!(missing_json["status"], "running");
        assert_eq!(missing_json["task_id"], "task-miss019");
        assert_eq!(missing_json["output_file_missing"], true);
    }
}
