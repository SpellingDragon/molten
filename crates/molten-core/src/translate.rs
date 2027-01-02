use std::collections::HashSet;
use std::sync::LazyLock;

use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::config::AcpDriverConfig;

pub const IMAGE_TOKEN_ESTIMATE: u64 = 1024;
const EFFORTS: &[&str] = &[
    "off", "none", "minimal", "low", "medium", "high", "xhigh", "max",
];

static EFFORT_SUFFIX_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"-(off|none|minimal|low|medium|high|xhigh|max)$").unwrap());
static PAREN_TRAIL_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\s*\([^)]*\)\s*$").unwrap());

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelEntry {
    pub id: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedModel {
    pub id: String,
    pub base: String,
    pub effort: String,
}

fn effort_rank(e: &str) -> Option<u8> {
    match e {
        "off" | "none" => Some(0),
        "minimal" | "low" => Some(1),
        "medium" => Some(2),
        "high" => Some(3),
        "xhigh" => Some(4),
        "max" => Some(5),
        _ => None,
    }
}

fn unique_efforts(list: &[&str]) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for &e in list {
        if effort_rank(e).is_some() && seen.insert(e) {
            out.push(e.to_string());
        }
    }
    out
}

pub fn strip_effort_suffix(id: &str) -> (&str, Option<&str>) {
    if let Some(m) = EFFORT_SUFFIX_RE.find(id) {
        (&id[..m.start()], Some(&id[m.start() + 1..]))
    } else {
        (id, None)
    }
}

/// Strip a trailing `-YYYYMMDD` date snapshot suffix (years `2000..=2099`, valid month/day bounds)
/// when the preceding model name is non-empty.
pub fn strip_date_suffix(id: &str) -> &str {
    let bytes = id.as_bytes();
    if bytes.len() <= 9 || bytes[bytes.len() - 9] != b'-' {
        return id;
    }
    let suffix = &bytes[bytes.len() - 8..];
    if !suffix.iter().all(u8::is_ascii_digit) {
        return id;
    }
    let month = (suffix[4] - b'0') * 10 + (suffix[5] - b'0');
    let day = (suffix[6] - b'0') * 10 + (suffix[7] - b'0');
    if &suffix[..2] == b"20" && (1..=12).contains(&month) && (1..=31).contains(&day) {
        &id[..bytes.len() - 9]
    } else {
        id
    }
}

fn normalize_model_key(base: &str) -> String {
    strip_date_suffix(base).replace('.', "-")
}

fn resolve_for_exact_base(ids: &[&str], base: &str, want: &str) -> Option<ResolvedModel> {
    let for_base: Vec<&str> = ids
        .iter()
        .copied()
        .filter(|&x| strip_effort_suffix(x).0 == base)
        .collect();
    if for_base.is_empty() {
        return None;
    }
    for e in [want, "xhigh", "high", "medium", "low", "none"] {
        let target = format!("{base}-{e}");
        if let Some(&hit) = for_base.iter().find(|&&x| x == target) {
            return Some(ResolvedModel {
                id: hit.to_string(),
                base: base.to_string(),
                effort: e.to_string(),
            });
        }
    }
    Some(ResolvedModel {
        id: base.to_string(),
        base: base.to_string(),
        effort: want.to_string(),
    })
}

pub fn base_models(models: &[ModelEntry]) -> Vec<ModelEntry> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for m in models {
        let (base, _) = strip_effort_suffix(&m.id);
        if seen.insert(base.to_string()) {
            let raw_name = if m.name.is_empty() { &m.id } else { &m.name };
            let clean_name = PAREN_TRAIL_RE.replace(raw_name, "").into_owned();
            out.push(ModelEntry {
                id: base.to_string(),
                name: clean_name,
            });
        }
    }
    out
}

pub fn resolve_model(
    models: &[ModelEntry],
    requested: &str,
    effort_override: Option<&str>,
) -> Option<ResolvedModel> {
    let tail = requested.rsplit('/').next().unwrap_or(requested).trim();
    if tail.is_empty() {
        return None;
    }
    let ids: Vec<&str> = models.iter().map(|m| m.id.as_str()).collect();
    let (base, suffix) = strip_effort_suffix(tail);
    let want = effort_override
        .filter(|e| EFFORTS.contains(e))
        .or(suffix)
        .unwrap_or("high");

    if let Some(hit) = resolve_for_exact_base(&ids, base, want) {
        return Some(hit);
    }

    let req_no_date = strip_date_suffix(base);
    if req_no_date != base
        && let Some(hit) = resolve_for_exact_base(&ids, req_no_date, want)
    {
        return Some(hit);
    }

    let req_norm = normalize_model_key(base);
    if let Some(matched_base) = ids
        .iter()
        .map(|id| strip_effort_suffix(id).0)
        .find(|entry_base| normalize_model_key(entry_base) == req_norm)
    {
        return resolve_for_exact_base(&ids, matched_base, want);
    }

    let lower_tail = tail.to_ascii_lowercase();
    let (lower_base, lower_suffix) = strip_effort_suffix(&lower_tail);
    if matches!(lower_base, "auto" | "default") {
        let first = models.first()?;
        let (default_base, _) = strip_effort_suffix(&first.id);
        let auto_want = effort_override
            .filter(|e| EFFORTS.contains(e))
            .or(lower_suffix)
            .unwrap_or("high");
        return resolve_for_exact_base(&ids, default_base, auto_want);
    }

    None
}

pub fn resolve_ephemeral_model(
    models: &[ModelEntry],
    primary: &ResolvedModel,
    kind: &str,
    acp_cfg: &AcpDriverConfig,
) -> ResolvedModel {
    if kind == "compaction" || models.is_empty() {
        return primary.clone();
    }
    let ids: Vec<&str> = models.iter().map(|m| m.id.as_str()).collect();
    let raw_effort = acp_cfg
        .ephemeral_effort
        .as_deref()
        .map(|s| s.trim().to_ascii_lowercase())
        .unwrap_or_default();
    let has_explicit_effort = effort_rank(&raw_effort).is_some();
    let raw_target = if has_explicit_effort {
        raw_effort.as_str()
    } else {
        "low"
    };
    let base_order = unique_efforts(&[raw_target, "low", "none", "medium", "high", "xhigh"]);

    if let Some(configured) = acp_cfg
        .ephemeral_model
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let id = configured.rsplit('/').next().unwrap_or(configured);
        let (base, suffix) = strip_effort_suffix(id);
        let cfg_order = match suffix {
            Some(suf) if has_explicit_effort => {
                unique_efforts(&[raw_target, suf, "low", "none", "medium", "high", "xhigh"])
            }
            Some(suf) => {
                unique_efforts(&[suf, raw_target, "low", "none", "medium", "high", "xhigh"])
            }
            None => base_order.clone(),
        };
        for e in &cfg_order {
            let cand = format!("{base}-{e}");
            if ids.contains(&cand.as_str()) {
                return ResolvedModel {
                    id: cand,
                    base: base.to_string(),
                    effort: e.clone(),
                };
            }
        }
        if ids.contains(&base) {
            let chosen_effort = if has_explicit_effort {
                raw_target
            } else {
                suffix.unwrap_or(raw_target)
            };
            return ResolvedModel {
                id: base.to_string(),
                base: base.to_string(),
                effort: chosen_effort.to_string(),
            };
        }
    }

    let max_rank = effort_rank(&primary.effort).unwrap_or(5);
    for e in &base_order {
        if effort_rank(e).unwrap_or(5) > max_rank {
            continue;
        }
        let cand = format!("{}-{e}", primary.base);
        if ids.contains(&cand.as_str()) {
            return ResolvedModel {
                id: cand,
                base: primary.base.clone(),
                effort: e.clone(),
            };
        }
    }
    primary.clone()
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpstreamUsage {
    #[serde(default)]
    pub input_tokens: u64,
    #[serde(default)]
    pub cached_read_tokens: u64,
    #[serde(default)]
    pub output_tokens: u64,
    #[serde(default)]
    pub thought_tokens: u64,
    #[serde(default)]
    pub total_tokens: Option<u64>,
}

pub fn acp_usage_value(u: &UpstreamUsage) -> Value {
    let input = u.input_tokens + u.cached_read_tokens;
    let total = u.total_tokens.unwrap_or(input + u.output_tokens);
    json!({
        "prompt_tokens": input,
        "completion_tokens": u.output_tokens,
        "total_tokens": total,
        "completion_tokens_details": { "reasoning_tokens": u.thought_tokens },
        "prompt_tokens_details": { "cached_tokens": u.cached_read_tokens },
    })
}

fn ascii_unit(b: u8) -> u64 {
    if b.is_ascii_alphanumeric() {
        27
    } else if b == b' ' {
        12
    } else if (9..=13).contains(&b) {
        25
    } else {
        45
    }
}

fn is_base64_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/' | b'=' | b'-' | b'_')
}

fn is_cjk_char(c: char) -> bool {
    let u = c as u32;
    (0x2e80..=0x2fdf).contains(&u)
        || (0x3000..=0x31ff).contains(&u)
        || (0x3400..=0x4dbf).contains(&u)
        || (0x4e00..=0x9fff).contains(&u)
        || (0xac00..=0xd7af).contains(&u)
        || (0xf900..=0xfaff).contains(&u)
        || (0xfe30..=0xfe4f).contains(&u)
        || (0xff00..=0xffef).contains(&u)
        || (0x1100..=0x11ff).contains(&u)
}

fn skip_data_image_base64(bytes: &[u8], i: usize) -> Option<usize> {
    if i > 0 && bytes[i - 1] < 128 && ascii_unit(bytes[i - 1]) == 27 {
        return None;
    }
    if i + 11 > bytes.len() || !bytes[i..i + 11].eq_ignore_ascii_case(b"data:image/") {
        return None;
    }
    let limit = bytes.len().min(i + 96);
    let mut j = i + 11;
    while j < limit {
        let ch = bytes[j];
        if ch == b';' {
            if j + 8 <= bytes.len() && bytes[j..j + 8].eq_ignore_ascii_case(b";base64,") {
                let mut k = j + 8;
                while k < bytes.len() && bytes[k] < 128 && is_base64_byte(bytes[k]) {
                    k += 1;
                }
                return (k > j + 8).then_some(k);
            }
            j += 1;
            continue;
        }
        if (ch < 128 && ascii_unit(ch) == 27) || matches!(ch, b'.' | b'+' | b'-' | b'_' | b'=') {
            j += 1;
            continue;
        }
        return None;
    }
    None
}

pub fn estimate_text_tokens(text: &str) -> u64 {
    if text.is_empty() {
        return 0;
    }
    let bytes = text.as_bytes();
    let n = bytes.len();
    let mut units: u64 = 0;
    let mut i = 0usize;
    while i < n {
        let b = bytes[i];
        if b < 0x80 {
            if (b == b'd' || b == b'D')
                && i + 20 < n
                && bytes[i + 4] == b':'
                && let Some(end) = skip_data_image_base64(bytes, i)
            {
                units += IMAGE_TOKEN_ESTIMATE * 100;
                i = end;
                continue;
            }
            units += ascii_unit(b);
            i += 1;
            continue;
        }
        let rest = &text[i..];
        let Some(ch) = rest.chars().next() else {
            break;
        };
        let code = ch as u32;
        if code > 0xffff {
            units += 150;
        } else if is_cjk_char(ch) {
            units += 100;
        } else if code <= 0x024f {
            units += 45;
        } else {
            units += 90;
        }
        i += ch.len_utf8();
    }
    1.max((units + 50) / 100)
}

fn safe_json(v: &Value) -> String {
    if let Some(s) = v.as_str() {
        s.to_string()
    } else {
        v.to_string()
    }
}

pub fn estimate_tool_calls_tokens(tool_calls: &[Value]) -> u64 {
    let mut total = 0u64;
    for tc in tool_calls {
        let Some(obj) = tc.as_object() else {
            continue;
        };
        total += 4;
        if let Some(id) = obj.get("id").and_then(Value::as_str)
            && !id.is_empty()
        {
            total += estimate_text_tokens(id);
        }
        if let Some(func) = obj.get("function").and_then(Value::as_object) {
            if let Some(name) = func.get("name").and_then(Value::as_str)
                && !name.is_empty()
            {
                total += estimate_text_tokens(name);
            }
            if let Some(args) = func.get("arguments") {
                total += estimate_text_tokens(&safe_json(args));
            }
        } else {
            if let Some(name) = obj.get("name").and_then(Value::as_str)
                && !name.is_empty()
            {
                total += estimate_text_tokens(name);
            }
            if let Some(args) = obj.get("arguments").or_else(|| obj.get("input")) {
                total += estimate_text_tokens(&safe_json(args));
            }
        }
    }
    total
}

fn estimate_content_tokens(content: &Value, depth: usize) -> u64 {
    if let Some(s) = content.as_str() {
        return estimate_text_tokens(s);
    }
    let Some(arr) = content.as_array() else {
        return 0;
    };
    let mut total = 0u64;
    for part in arr {
        if let Some(s) = part.as_str() {
            total += estimate_text_tokens(s);
            continue;
        }
        let Some(obj) = part.as_object() else {
            continue;
        };
        let ty = obj.get("type").and_then(Value::as_str).unwrap_or("");
        match ty {
            "image_url" | "input_image" | "image" => {
                let detail = obj
                    .get("detail")
                    .or_else(|| obj.get("image_url").and_then(|u| u.get("detail")))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                total += if detail.eq_ignore_ascii_case("low") {
                    258
                } else {
                    IMAGE_TOKEN_ESTIMATE
                };
            }
            "input_audio" | "audio" | "file" | "input_file" => {
                if let Some(t) = obj.get("text").and_then(Value::as_str) {
                    total += estimate_text_tokens(t);
                } else {
                    total += 258;
                }
            }
            "tool_use" => {
                total += 4
                    + estimate_text_tokens(obj.get("name").and_then(Value::as_str).unwrap_or(""))
                    + estimate_text_tokens(obj.get("id").and_then(Value::as_str).unwrap_or(""));
                if let Some(inp) = obj.get("input") {
                    total += estimate_text_tokens(&safe_json(inp));
                }
            }
            "tool_result" => {
                total += 4 + estimate_text_tokens(
                    obj.get("tool_use_id").and_then(Value::as_str).unwrap_or(""),
                );
                if depth < 4
                    && let Some(inner) = obj.get("content")
                {
                    total += estimate_content_tokens(inner, depth + 1);
                }
            }
            _ => {
                if let Some(t) = obj.get("text").and_then(Value::as_str) {
                    total += estimate_text_tokens(t);
                } else if let Some(r) = obj.get("refusal").and_then(Value::as_str) {
                    total += estimate_text_tokens(r);
                } else {
                    total += estimate_text_tokens(&safe_json(part));
                }
            }
        }
    }
    total
}

pub fn estimate_window_tokens(body: &Value) -> u64 {
    let mut total = 0u64;
    if let Some(messages) = body.get("messages").and_then(Value::as_array) {
        for msg in messages {
            let Some(obj) = msg.as_object() else {
                continue;
            };
            total += 4;
            if let Some(name) = obj.get("name").and_then(Value::as_str)
                && !name.is_empty()
            {
                total += estimate_text_tokens(name) + 1;
            }
            if let Some(content) = obj.get("content") {
                total += estimate_content_tokens(content, 0);
            }
            if let Some(rc) = obj
                .get("reasoning_content")
                .or_else(|| obj.get("reasoning"))
                .and_then(Value::as_str)
                && !rc.is_empty()
            {
                total += estimate_text_tokens(rc);
            }
            if let Some(tcid) = obj.get("tool_call_id").and_then(Value::as_str)
                && !tcid.is_empty()
            {
                total += estimate_text_tokens(tcid) + 2;
            }
            if let Some(tcs) = obj.get("tool_calls").and_then(Value::as_array) {
                total += estimate_tool_calls_tokens(tcs);
            }
            if let Some(fc) = obj.get("function_call")
                && fc.is_object()
            {
                total += estimate_tool_calls_tokens(&[json!({ "function": fc })]);
            }
        }
    }
    if body.get("tool_choice").and_then(Value::as_str) != Some("none")
        && let Some(tools) = body.get("tools").and_then(Value::as_array)
    {
        for tool in tools {
            if tool.is_object() {
                total += estimate_text_tokens(&safe_json(tool));
            }
        }
    }
    total
}

pub fn window_usage(
    window_tokens: u64,
    upstream_usage: Option<&UpstreamUsage>,
    output_text: Option<&str>,
    thought_text: Option<&str>,
    tool_calls_payload: Option<&[Value]>,
) -> Value {
    let prompt_tokens = window_tokens;
    let raw_in = upstream_usage.map(|u| u.input_tokens).unwrap_or(0);
    let raw_cached = upstream_usage.map(|u| u.cached_read_tokens).unwrap_or(0);
    let raw_out = upstream_usage.map(|u| u.output_tokens).unwrap_or(0);
    let raw_thought = upstream_usage.map(|u| u.thought_tokens).unwrap_or(0);
    let upstream_in = raw_in + raw_cached;
    let has_real_usage = upstream_in > 0 || raw_out > 0;

    let mut cached_tokens = 0u64;
    if prompt_tokens > 0 && upstream_in > 0 && raw_cached > 0 {
        let ratio = (raw_cached as f64 / upstream_in as f64).min(1.0);
        let projected = ((prompt_tokens as f64 * ratio).round() as u64).min(prompt_tokens);
        cached_tokens = projected.min(raw_cached);
    }

    let completion_tokens = if raw_out > 0 {
        raw_out
    } else {
        output_text
            .filter(|s| !s.is_empty())
            .map(estimate_text_tokens)
            .unwrap_or(0)
            + tool_calls_payload
                .map(estimate_tool_calls_tokens)
                .unwrap_or(0)
    };

    let reasoning_tokens = if raw_thought > 0 {
        raw_thought
    } else {
        thought_text
            .filter(|s| !s.is_empty())
            .map(estimate_text_tokens)
            .unwrap_or(0)
    };

    let mut magpie_estimated = None;
    let mut magpie_deferred = None;
    if !has_real_usage {
        if prompt_tokens + completion_tokens > 0 {
            magpie_estimated = Some(json!({
                "prompt_tokens": prompt_tokens,
                "completion_tokens": completion_tokens,
            }));
        }
    } else {
        let window_unmatched_in = prompt_tokens.saturating_sub(cached_tokens);
        let est_in = window_unmatched_in.saturating_sub(raw_in);
        let est_out = if raw_out > 0 { 0 } else { completion_tokens };
        let def_in = raw_in.saturating_sub(window_unmatched_in);
        let def_cached = raw_cached.saturating_sub(cached_tokens);
        let def_prompt = def_in + def_cached;
        if est_in + est_out > 0 {
            magpie_estimated = Some(json!({
                "prompt_tokens": est_in,
                "completion_tokens": est_out,
            }));
        }
        if def_prompt > 0 {
            magpie_deferred = Some(json!({
                "prompt_tokens": def_prompt,
                "completion_tokens": 0,
                "cached_tokens": def_cached,
                "cache_write_tokens": 0,
            }));
        }
    }

    let mut out = Map::new();
    out.insert("prompt_tokens".into(), json!(prompt_tokens));
    out.insert("completion_tokens".into(), json!(completion_tokens));
    out.insert(
        "total_tokens".into(),
        json!(prompt_tokens + completion_tokens),
    );
    out.insert(
        "completion_tokens_details".into(),
        json!({ "reasoning_tokens": reasoning_tokens }),
    );
    out.insert(
        "prompt_tokens_details".into(),
        json!({ "cached_tokens": cached_tokens }),
    );
    if let Some(est) = magpie_estimated {
        out.insert("magpie_estimated".into(), est);
    }
    if let Some(def) = magpie_deferred {
        out.insert("magpie_deferred".into(), def);
    }
    Value::Object(out)
}

#[derive(Debug, Clone, Default)]
pub struct StreamDelta {
    pub content: Option<String>,
    pub reasoning: Option<String>,
    pub tool: bool,
    pub failed: Option<String>,
}

fn is_bridge_plumbing(update: &Value) -> bool {
    let args = update.get("args").or_else(|| update.get("rawInput"));
    if let Some(server) = args
        .and_then(|a| a.get("ServerName"))
        .and_then(Value::as_str)
        && server.starts_with("local_mcp")
    {
        return true;
    }
    let name = update.get("name").and_then(Value::as_str).unwrap_or("");
    let title = update.get("title").and_then(Value::as_str).unwrap_or("");
    if name == "call_mcp_tool"
        || name.starts_with("mcp_")
        || title == "call_mcp_tool"
        || title.starts_with("mcp_")
    {
        return true;
    }
    let args_json = args
        .map(Value::to_string)
        .unwrap_or_else(|| "{}".to_string());
    args_json.contains("/antigravity-cli/mcp/") || title.contains("/antigravity-cli/mcp/")
}

pub fn delta_of(update: &Value) -> Option<StreamDelta> {
    let kind = update.get("sessionUpdate").and_then(Value::as_str)?;
    match kind {
        "agent_thought_chunk" => {
            let t = update
                .get("content")
                .and_then(|c| c.get("text"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())?;
            Some(StreamDelta {
                reasoning: Some(t.to_string()),
                ..Default::default()
            })
        }
        "agent_message_chunk" => {
            let t = update
                .get("content")
                .and_then(|c| c.get("text"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())?;
            Some(StreamDelta {
                content: Some(t.to_string()),
                ..Default::default()
            })
        }
        "tool_call" => {
            if is_bridge_plumbing(update) {
                return None;
            }
            let name = update
                .get("name")
                .or_else(|| update.get("title"))
                .and_then(Value::as_str)
                .unwrap_or("");
            let args = update
                .get("args")
                .or_else(|| update.get("rawInput"))
                .map(Value::to_string)
                .unwrap_or_else(|| "{}".to_string());
            Some(StreamDelta {
                reasoning: Some(format!("▶ {name} {args}\n")),
                tool: true,
                ..Default::default()
            })
        }
        "tool_call_update" => {
            let status = update.get("status").and_then(Value::as_str).unwrap_or("");
            if status != "completed" && status != "failed" {
                return None;
            }
            if is_bridge_plumbing(update) {
                return None;
            }
            let mark = if status == "failed" {
                "\u{2716}"
            } else {
                "\u{2714}"
            };
            let name = update.get("name").and_then(Value::as_str).unwrap_or("");
            let title = update.get("title").and_then(Value::as_str).unwrap_or("");
            let title_part = if title.is_empty() {
                String::new()
            } else {
                format!(" — {title}")
            };
            let failed = if status == "failed" {
                let fallback = update
                    .get("toolCallId")
                    .and_then(Value::as_str)
                    .unwrap_or("tool");
                Some(if name.is_empty() {
                    fallback.to_string()
                } else {
                    name.to_string()
                })
            } else {
                None
            };
            Some(StreamDelta {
                reasoning: Some(format!("{mark} {name}{title_part}\n")),
                tool: true,
                failed,
                content: None,
            })
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(id: &str, name: &str) -> ModelEntry {
        ModelEntry {
            id: id.to_string(),
            name: name.to_string(),
        }
    }

    #[test]
    fn strip_date_suffix_handles_valid_and_invalid_inputs() {
        assert_eq!(
            strip_date_suffix("claude-sonnet-4-5-20250929"),
            "claude-sonnet-4-5"
        );
        assert_eq!(strip_date_suffix("gpt-5-20250807"), "gpt-5");
        assert_eq!(
            strip_date_suffix("gemini-2.5-pro-20250506"),
            "gemini-2.5-pro"
        );
        assert_eq!(
            strip_date_suffix("claude-3-5-sonnet-20241022"),
            "claude-3-5-sonnet"
        );
        assert_eq!(strip_date_suffix("a-20260101"), "a");
        assert_eq!(strip_date_suffix("中文-20250929"), "中文");

        assert_eq!(strip_date_suffix(""), "");
        assert_eq!(strip_date_suffix("-20250929"), "-20250929");
        assert_eq!(strip_date_suffix("model-2025092"), "model-2025092");
        assert_eq!(strip_date_suffix("model-202509291"), "model-202509291");
        assert_eq!(strip_date_suffix("model-19991231"), "model-19991231");
        assert_eq!(strip_date_suffix("model-20250001"), "model-20250001");
        assert_eq!(strip_date_suffix("model-20251301"), "model-20251301");
        assert_eq!(strip_date_suffix("model-20250100"), "model-20250100");
        assert_eq!(strip_date_suffix("model-20250132"), "model-20250132");
        assert_eq!(strip_date_suffix("model-2025ab01"), "model-2025ab01");
        assert_eq!(
            strip_date_suffix("model-20250929-high"),
            "model-20250929-high"
        );
    }

    #[test]
    fn resolve_model_handles_date_suffix_bidirectionally() {
        let undated = vec![
            entry("claude-sonnet-4-5-high", "Claude Sonnet 4.5 (High)"),
            entry("claude-sonnet-4-5-low", "Claude Sonnet 4.5 (Low)"),
        ];
        assert_eq!(
            resolve_model(&undated, "claude-sonnet-4-5-20250929", None),
            Some(ResolvedModel {
                id: "claude-sonnet-4-5-high".into(),
                base: "claude-sonnet-4-5".into(),
                effort: "high".into(),
            })
        );
        assert_eq!(
            resolve_model(&undated, "claude-sonnet-4-5-20250929-low", None),
            Some(ResolvedModel {
                id: "claude-sonnet-4-5-low".into(),
                base: "claude-sonnet-4-5".into(),
                effort: "low".into(),
            })
        );
        assert_eq!(
            resolve_model(
                &undated,
                "anthropic/claude-sonnet-4-5-20250929-high",
                Some("low")
            ),
            Some(ResolvedModel {
                id: "claude-sonnet-4-5-low".into(),
                base: "claude-sonnet-4-5".into(),
                effort: "low".into(),
            })
        );

        let dated = vec![
            entry(
                "claude-sonnet-4-5-20250929-high",
                "Claude Sonnet 4.5 (High)",
            ),
            entry("claude-sonnet-4-5-20250929-low", "Claude Sonnet 4.5 (Low)"),
            entry("gpt-5-20250807", "GPT-5"),
        ];
        assert_eq!(
            resolve_model(&dated, "claude-sonnet-4-5", None),
            Some(ResolvedModel {
                id: "claude-sonnet-4-5-20250929-high".into(),
                base: "claude-sonnet-4-5-20250929".into(),
                effort: "high".into(),
            })
        );
        assert_eq!(
            resolve_model(&dated, "claude-sonnet-4-5-low", None),
            Some(ResolvedModel {
                id: "claude-sonnet-4-5-20250929-low".into(),
                base: "claude-sonnet-4-5-20250929".into(),
                effort: "low".into(),
            })
        );
        assert_eq!(
            resolve_model(&dated, "claude-sonnet-4-5-20250101-low", None),
            Some(ResolvedModel {
                id: "claude-sonnet-4-5-20250929-low".into(),
                base: "claude-sonnet-4-5-20250929".into(),
                effort: "low".into(),
            })
        );
        assert_eq!(
            resolve_model(&dated, "gpt-5", None),
            Some(ResolvedModel {
                id: "gpt-5-20250807".into(),
                base: "gpt-5-20250807".into(),
                effort: "high".into(),
            })
        );

        let mixed = vec![
            entry("claude-sonnet-4-5-high", "Undated"),
            entry("claude-sonnet-4-5-20250929-low", "Dated Low"),
        ];
        assert_eq!(
            resolve_model(&mixed, "claude-sonnet-4-5-20250929-low", None),
            Some(ResolvedModel {
                id: "claude-sonnet-4-5-20250929-low".into(),
                base: "claude-sonnet-4-5-20250929".into(),
                effort: "low".into(),
            })
        );
    }

    #[test]
    fn resolve_model_handles_auto_and_default_aliases() {
        let models = vec![
            entry("gemini-2.5-pro-high", "Gemini 2.5 Pro (High)"),
            entry("gemini-2.5-pro-low", "Gemini 2.5 Pro (Low)"),
            entry("claude-sonnet-4-5-high", "Claude Sonnet 4.5 (High)"),
        ];
        assert_eq!(
            resolve_model(&models, "auto", None),
            Some(ResolvedModel {
                id: "gemini-2.5-pro-high".into(),
                base: "gemini-2.5-pro".into(),
                effort: "high".into(),
            })
        );
        assert_eq!(
            resolve_model(&models, "default", None),
            Some(ResolvedModel {
                id: "gemini-2.5-pro-high".into(),
                base: "gemini-2.5-pro".into(),
                effort: "high".into(),
            })
        );
        assert_eq!(
            resolve_model(&models, "molten/auto", None),
            Some(ResolvedModel {
                id: "gemini-2.5-pro-high".into(),
                base: "gemini-2.5-pro".into(),
                effort: "high".into(),
            })
        );
        assert_eq!(
            resolve_model(&models, "provider/AUTO-LOW", None),
            Some(ResolvedModel {
                id: "gemini-2.5-pro-low".into(),
                base: "gemini-2.5-pro".into(),
                effort: "low".into(),
            })
        );
        assert_eq!(
            resolve_model(&models, "Default-XHigh", None),
            Some(ResolvedModel {
                id: "gemini-2.5-pro-high".into(),
                base: "gemini-2.5-pro".into(),
                effort: "high".into(),
            })
        );
        assert_eq!(
            resolve_model(&models, "molten/default-low", None),
            Some(ResolvedModel {
                id: "gemini-2.5-pro-low".into(),
                base: "gemini-2.5-pro".into(),
                effort: "low".into(),
            })
        );
        assert_eq!(
            resolve_model(&models, "provider/auto-low", Some("high")),
            Some(ResolvedModel {
                id: "gemini-2.5-pro-high".into(),
                base: "gemini-2.5-pro".into(),
                effort: "high".into(),
            })
        );
        assert_eq!(resolve_model(&models, "auto-foo", None), None);
        assert_eq!(resolve_model(&models, "auto-20250929", None), None);
        assert_eq!(resolve_model(&models, "my-default", None), None);

        assert_eq!(resolve_model(&[], "auto", None), None);
        assert_eq!(resolve_model(&[], "default", None), None);
        assert_eq!(resolve_model(&[], "molten/auto-low", None), None);

        let bare = vec![entry("custom-model", "Custom")];
        assert_eq!(
            resolve_model(&bare, "default-low", None),
            Some(ResolvedModel {
                id: "custom-model".into(),
                base: "custom-model".into(),
                effort: "low".into(),
            })
        );

        let explicit_auto = vec![
            entry("gemini-2.5-pro-high", "Gemini 2.5 Pro (High)"),
            entry("auto-low", "Auto (Low)"),
        ];
        assert_eq!(
            resolve_model(&explicit_auto, "auto", None),
            Some(ResolvedModel {
                id: "auto-low".into(),
                base: "auto".into(),
                effort: "low".into(),
            })
        );
    }

    #[test]
    fn resolve_model_supports_same_family_dot_dash_passthrough() {
        let hyphen_models = vec![
            entry("claude-sonnet-4-5-high", "Claude Sonnet 4.5 (High)"),
            entry("claude-sonnet-4-5-low", "Claude Sonnet 4.5 (Low)"),
        ];
        assert_eq!(
            resolve_model(&hyphen_models, "claude-sonnet-4.5", None),
            Some(ResolvedModel {
                id: "claude-sonnet-4-5-high".into(),
                base: "claude-sonnet-4-5".into(),
                effort: "high".into(),
            })
        );
        assert_eq!(
            resolve_model(&hyphen_models, "claude-sonnet-4.5-low", None),
            Some(ResolvedModel {
                id: "claude-sonnet-4-5-low".into(),
                base: "claude-sonnet-4-5".into(),
                effort: "low".into(),
            })
        );
        assert_eq!(
            resolve_model(&hyphen_models, "claude-sonnet-4.6", None),
            None
        );

        let dot_models = vec![entry("claude-sonnet-4.5-high", "Claude Sonnet 4.5 (High)")];
        assert_eq!(
            resolve_model(&dot_models, "claude-sonnet-4-5", None),
            Some(ResolvedModel {
                id: "claude-sonnet-4.5-high".into(),
                base: "claude-sonnet-4.5".into(),
                effort: "high".into(),
            })
        );
        assert_eq!(
            resolve_model(&dot_models, "claude-sonnet-4-5-20250929", None),
            Some(ResolvedModel {
                id: "claude-sonnet-4.5-high".into(),
                base: "claude-sonnet-4.5".into(),
                effort: "high".into(),
            })
        );

        let dated_hyphen = vec![
            entry(
                "claude-sonnet-4-5-20250929-high",
                "Claude Sonnet 4.5 (High)",
            ),
            entry("claude-sonnet-4-5-20250929-low", "Claude Sonnet 4.5 (Low)"),
        ];
        assert_eq!(
            resolve_model(&dated_hyphen, "claude-sonnet-4.5-low", None),
            Some(ResolvedModel {
                id: "claude-sonnet-4-5-20250929-low".into(),
                base: "claude-sonnet-4-5-20250929".into(),
                effort: "low".into(),
            })
        );
    }

    #[test]
    fn resolve_model_rejects_cross_vendor_and_prefix_collisions() {
        let non_claude = vec![
            entry("gemini-2.5-pro-high", "Gemini 2.5 Pro (High)"),
            entry("deepseek-r1-high", "DeepSeek R1 (High)"),
            entry("foo-bar", "Foo Bar"),
        ];
        assert_eq!(resolve_model(&non_claude, "claude-opus-4-1", None), None);
        assert_eq!(resolve_model(&non_claude, "gpt-5", None), None);
        assert_eq!(
            resolve_model(&non_claude, "nonexistent-model-xyz", None),
            None
        );
        assert_eq!(resolve_model(&non_claude, "", None), None);
        assert_eq!(resolve_model(&non_claude, "   ", None), None);
        assert_eq!(resolve_model(&non_claude, "molten/", None), None);
        assert_eq!(resolve_model(&non_claude, "foo", None), None);
    }

    #[test]
    fn base_models_and_effort_suffix_preserve_existing_behavior() {
        let models = vec![
            entry("gemini-2.5-pro-high", "Gemini 2.5 Pro (High)"),
            entry("gemini-2.5-pro-low", "Gemini 2.5 Pro (Low)"),
            entry(
                "claude-sonnet-4-5-20250929-high",
                "Claude Sonnet 4.5 (High)",
            ),
        ];
        assert_eq!(
            base_models(&models),
            vec![
                entry("gemini-2.5-pro", "Gemini 2.5 Pro"),
                entry("claude-sonnet-4-5-20250929", "Claude Sonnet 4.5"),
            ]
        );
        assert_eq!(
            strip_effort_suffix("gemini-2.5-pro-low"),
            ("gemini-2.5-pro", Some("low"))
        );
        assert_eq!(
            strip_effort_suffix("gemini-2.5-pro"),
            ("gemini-2.5-pro", None)
        );
        assert_eq!(
            resolve_model(&models, "gemini-2.5-pro", Some("low")),
            Some(ResolvedModel {
                id: "gemini-2.5-pro-low".into(),
                base: "gemini-2.5-pro".into(),
                effort: "low".into(),
            })
        );
    }
}
