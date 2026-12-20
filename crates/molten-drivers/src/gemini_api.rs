use std::collections::HashMap;
use std::sync::LazyLock;
use std::time::Duration;

use futures_util::StreamExt;
use molten_core::anchors::tool_text;
use molten_core::config::MoltenConfig;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha1::{Digest, Sha1};

use crate::DriverError;

const HISTORY_NOTE: &str = "[image omitted from history]";

static DATA_URL_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?is)^data:(image/[a-z0-9.+-]+);base64,(.+)$").unwrap());
static GEMINI_THINKING_MODEL_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^gemini-(3|2\.5)").unwrap());
static RETRY_DELAY_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^(\d+(?:\.\d+)?)s$").unwrap());

fn sniff_mime(buf: &[u8]) -> Option<&'static str> {
    if buf.len() >= 8 && &buf[..4] == b"\x89PNG" {
        return Some("image/png");
    }
    if buf.len() >= 3 && buf[..3] == [0xff, 0xd8, 0xff] {
        return Some("image/jpeg");
    }
    if buf.len() >= 6 && &buf[..4] == b"GIF8" {
        return Some("image/gif");
    }
    if buf.len() >= 12 && &buf[..4] == b"RIFF" && &buf[8..12] == b"WEBP" {
        return Some("image/webp");
    }
    None
}

fn sanitize_schema(schema: &Value) -> Value {
    match schema {
        Value::Array(arr) => Value::Array(arr.iter().map(sanitize_schema).collect()),
        Value::Object(map) => {
            let mut out = Map::new();
            for (k, v) in map {
                if matches!(k.as_str(), "$schema" | "additionalProperties" | "strict") {
                    continue;
                }
                out.insert(k.clone(), sanitize_schema(v));
            }
            Value::Object(out)
        }
        other => other.clone(),
    }
}

fn thinking_budget(effort: &str) -> Option<u64> {
    match effort.to_ascii_lowercase().as_str() {
        "low" => Some(1024),
        "medium" => Some(8192),
        "high" => Some(24576),
        "xhigh" => Some(32768),
        _ => None,
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ConvertStats {
    pub clipped_media: usize,
    pub clipped_turns: usize,
    pub entries: usize,
    pub bytes: usize,
}

fn push_content(contents: &mut Vec<Value>, role: &str, mut parts: Vec<Value>) {
    if let Some(last) = contents.last_mut()
        && last.get("role").and_then(Value::as_str) == Some(role)
        && let Some(arr) = last.get_mut("parts").and_then(Value::as_array_mut)
    {
        arr.append(&mut parts);
        return;
    }
    contents.push(json!({ "role": role, "parts": parts }));
}

async fn image_part(
    client: &reqwest::Client,
    url: &str,
    images_left: &mut usize,
    bytes_left: &mut usize,
    max_image_bytes: usize,
) -> Value {
    if *images_left == 0 || *bytes_left == 0 {
        return json!({ "text": HISTORY_NOTE });
    }
    if let Some(caps) = DATA_URL_RE.captures(url.trim()) {
        let mime = caps[1].to_ascii_lowercase();
        let data: String = caps[2].chars().filter(|c| !c.is_whitespace()).collect();
        let approx_bytes = (data.len() * 3) / 4;
        if *images_left > 0 && approx_bytes <= *bytes_left {
            *images_left -= 1;
            *bytes_left -= approx_bytes;
            return json!({ "inlineData": { "mimeType": mime, "data": data } });
        }
        return json!({ "text": HISTORY_NOTE });
    }
    if (url.starts_with("http://") || url.starts_with("https://"))
        && let Ok(res) = client.get(url).timeout(Duration::from_secs(8)).send().await
        && res.status().is_success()
        && let Ok(buf) = res.bytes().await
        && !buf.is_empty()
        && buf.len() <= max_image_bytes
        && buf.len() <= *bytes_left
        && let Some(mime) = sniff_mime(&buf)
    {
        use base64::Engine;
        let b64 = base64::engine::general_purpose::STANDARD.encode(&buf);
        *images_left -= 1;
        *bytes_left -= buf.len();
        return json!({ "inlineData": { "mimeType": mime, "data": b64 } });
    }
    json!({ "text": HISTORY_NOTE })
}

pub async fn convert_openai_to_gemini(
    client: &reqwest::Client,
    body: &Value,
    cfg: &MoltenConfig,
) -> (Value, ConvertStats) {
    let mut contents: Vec<Value> = Vec::new();
    let mut decls: Vec<Value> = Vec::new();
    let mut call_names: HashMap<String, String> = HashMap::new();
    let mut stats = ConvertStats::default();
    let mut system_parts: Vec<String> = Vec::new();

    let messages = body
        .get("messages")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let last_user = messages
        .iter()
        .rposition(|m| m.get("role").and_then(Value::as_str) == Some("user"));
    let mut images_left = cfg.max_latest_images;
    let mut bytes_left = cfg.max_turn_media_bytes;

    for (i, msg) in messages.iter().enumerate() {
        let role = msg.get("role").and_then(Value::as_str).unwrap_or("");
        if role == "system" || role == "developer" {
            let t = tool_text(msg.get("content").unwrap_or(&Value::Null));
            if !t.is_empty() {
                system_parts.push(t);
            }
            continue;
        }
        let latest = last_user.is_some_and(|lu| i >= lu) && role != "assistant";
        if role == "tool" {
            let tcid = msg
                .get("tool_call_id")
                .and_then(Value::as_str)
                .unwrap_or("");
            let name = call_names
                .get(tcid)
                .cloned()
                .unwrap_or_else(|| "_tool".to_string());
            let txt = tool_text(msg.get("content").unwrap_or(&Value::Null));
            let res_txt = if txt.is_empty() { "(no output)" } else { &txt };
            push_content(
                &mut contents,
                "user",
                vec![json!({
                    "functionResponse": {
                        "name": name,
                        "response": { "result": res_txt }
                    }
                })],
            );
            continue;
        }
        if role == "assistant" {
            let mut parts = Vec::new();
            let t = tool_text(msg.get("content").unwrap_or(&Value::Null));
            if !t.is_empty() {
                parts.push(json!({ "text": t }));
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
                    if let Some(id) = call.get("id").and_then(Value::as_str) {
                        call_names.insert(id.to_string(), name.to_string());
                    }
                    let args_raw = call
                        .get("function")
                        .and_then(|f| f.get("arguments"))
                        .and_then(Value::as_str)
                        .unwrap_or("{}");
                    let args = serde_json::from_str::<Value>(args_raw)
                        .unwrap_or_else(|_| json!({ "value": args_raw }));
                    parts.push(json!({ "functionCall": { "name": name, "args": args } }));
                }
            }
            if !parts.is_empty() {
                push_content(&mut contents, "model", parts);
            }
            continue;
        }
        if role == "user" {
            let mut parts = Vec::new();
            match msg.get("content") {
                Some(Value::String(s)) => parts.push(json!({ "text": s })),
                Some(Value::Array(arr)) => {
                    for part in arr {
                        let ty = part.get("type").and_then(Value::as_str).unwrap_or("");
                        if ty == "text"
                            && let Some(t) = part.get("text").and_then(Value::as_str)
                        {
                            parts.push(json!({ "text": t }));
                        } else if ty == "image_url" || ty == "input_image" {
                            let url = part
                                .get("image_url")
                                .and_then(|u| {
                                    u.as_str().or_else(|| u.get("url").and_then(Value::as_str))
                                })
                                .unwrap_or("");
                            if !latest {
                                stats.clipped_media += 1;
                                parts.push(json!({ "text": HISTORY_NOTE }));
                            } else {
                                let p = image_part(
                                    client,
                                    url,
                                    &mut images_left,
                                    &mut bytes_left,
                                    cfg.max_image_bytes,
                                )
                                .await;
                                if p.get("text").is_some() {
                                    stats.clipped_media += 1;
                                }
                                parts.push(p);
                            }
                        } else if ty == "tool_result" {
                            let tr = tool_text(part.get("content").unwrap_or(&Value::Null));
                            parts.push(json!({ "text": tr }));
                        }
                    }
                }
                _ => {}
            }
            if !parts.is_empty() {
                push_content(&mut contents, "user", parts);
            }
        }
    }

    if body.get("tool_choice").and_then(Value::as_str) != Some("none")
        && let Some(tools) = body.get("tools").and_then(Value::as_array)
    {
        for tool in tools {
            if tool.get("type").and_then(Value::as_str) != Some("function") {
                continue;
            }
            let Some(fn_obj) = tool.get("function") else {
                continue;
            };
            let Some(name) = fn_obj
                .get("name")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            let params = fn_obj
                .get("parameters")
                .cloned()
                .unwrap_or_else(|| json!({ "type": "object", "properties": {} }));
            decls.push(json!({
                "name": name,
                "description": fn_obj.get("description").and_then(Value::as_str).unwrap_or(""),
                "parameters": sanitize_schema(&params),
            }));
        }
    }

    while contents.len() > cfg.max_contents {
        contents.remove(0);
        stats.clipped_turns += 1;
    }

    let build_req = |c: &[Value]| -> Value {
        let mut req = Map::new();
        req.insert("contents".into(), Value::Array(c.to_vec()));
        if !system_parts.is_empty() {
            req.insert(
                "systemInstruction".into(),
                json!({ "parts": [{ "text": system_parts.join("\n\n") }] }),
            );
        }
        if !decls.is_empty() {
            req.insert("tools".into(), json!([{ "functionDeclarations": decls }]));
        }
        let mut gen_cfg = Map::new();
        if let Some(t) = body.get("temperature").and_then(Value::as_f64) {
            gen_cfg.insert("temperature".into(), json!(t));
        }
        if let Some(tp) = body.get("top_p").and_then(Value::as_f64) {
            gen_cfg.insert("topP".into(), json!(tp));
        }
        if let Some(mt) = body.get("max_tokens").and_then(Value::as_u64) {
            gen_cfg.insert("maxOutputTokens".into(), json!(mt));
        }
        if let Some(stop) = body.get("stop") {
            if let Some(s) = stop.as_str() {
                gen_cfg.insert("stopSequences".into(), json!([s]));
            } else if let Some(arr) = stop.as_array() {
                let seqs: Vec<Value> = arr.iter().take(4).cloned().collect();
                gen_cfg.insert("stopSequences".into(), Value::Array(seqs));
            }
        }
        let eff = body
            .get("reasoning_effort")
            .and_then(Value::as_str)
            .or_else(|| {
                body.get("reasoning")
                    .and_then(|r| r.get("effort"))
                    .and_then(Value::as_str)
            })
            .unwrap_or("");
        let model = body.get("model").and_then(Value::as_str).unwrap_or("");
        if let Some(budget) = thinking_budget(eff)
            && GEMINI_THINKING_MODEL_RE.is_match(model)
        {
            gen_cfg.insert("thinkingConfig".into(), json!({ "thinkingBudget": budget }));
        }
        if !gen_cfg.is_empty() {
            req.insert("generationConfig".into(), Value::Object(gen_cfg));
        }
        Value::Object(req)
    };

    let mut request = build_req(&contents);
    let mut text = request.to_string();
    while text.len() > cfg.max_body_bytes && contents.len() > 2 {
        contents.remove(0);
        stats.clipped_turns += 1;
        request = build_req(&contents);
        text = request.to_string();
    }
    stats.entries = contents.len();
    stats.bytes = text.len();
    (request, stats)
}

fn sha1_12(val: &Value) -> String {
    let mut h = Sha1::new();
    h.update(val.to_string().as_bytes());
    let hex_str = hex::encode(h.finalize());
    hex_str[..12].to_string()
}

pub fn extract_gemini_chunk(chunk: &Value) -> (String, Vec<Value>, Option<Value>) {
    let g = chunk.get("response").unwrap_or(chunk);
    let cand = g
        .get("candidates")
        .and_then(Value::as_array)
        .and_then(|a| a.first());
    let parts = cand
        .and_then(|c| c.get("content"))
        .and_then(|c| c.get("parts"))
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);

    let mut text = String::new();
    let mut tool_calls = Vec::new();
    for p in parts {
        if let Some(t) = p.get("text").and_then(Value::as_str) {
            text.push_str(t);
        }
        if let Some(fc) = p.get("functionCall") {
            let id = fc
                .get("id")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned)
                .unwrap_or_else(|| format!("call_{}", sha1_12(fc)));
            let name = fc.get("name").and_then(Value::as_str).unwrap_or("");
            let args = fc
                .get("args")
                .map(Value::to_string)
                .unwrap_or_else(|| "{}".to_string());
            tool_calls.push(json!({
                "index": tool_calls.len(),
                "id": id,
                "type": "function",
                "function": { "name": name, "arguments": args }
            }));
        }
    }

    let usage = g.get("usageMetadata").map(|u| {
        let prompt = u
            .get("promptTokenCount")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let comp = u
            .get("candidatesTokenCount")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let total = u
            .get("totalTokenCount")
            .and_then(Value::as_u64)
            .unwrap_or(prompt + comp);
        json!({
            "prompt_tokens": prompt,
            "completion_tokens": comp,
            "total_tokens": total,
        })
    });
    (text, tool_calls, usage)
}

fn parse_retry_after(
    json_opt: Option<&Value>,
    headers: &reqwest::header::HeaderMap,
) -> Option<u64> {
    if let Some(hv) = headers.get("retry-after").and_then(|v| v.to_str().ok())
        && let Ok(secs) = hv.trim().parse::<u64>()
    {
        return Some(secs * 1000);
    }
    if let Some(details) = json_opt
        .and_then(|j| j.get("error"))
        .and_then(|e| e.get("details"))
        .and_then(Value::as_array)
    {
        for d in details {
            if let Some(delay) = d.get("retryDelay").and_then(Value::as_str)
                && let Some(caps) = RETRY_DELAY_RE.captures(delay)
                && let Ok(secs) = caps[1].parse::<f64>()
            {
                return Some((secs * 1000.0).round() as u64);
            }
        }
    }
    None
}

#[derive(Clone)]
pub struct GeminiApiClient {
    api_base: String,
    api_key: String,
    timeout_ms: u64,
    client: reqwest::Client,
}

impl GeminiApiClient {
    pub fn new(api_base: String, api_key: String, timeout_ms: u64) -> Self {
        Self {
            api_base: api_base.trim_end_matches('/').to_string(),
            api_key,
            timeout_ms,
            client: reqwest::Client::new(),
        }
    }

    pub fn http_client(&self) -> &reqwest::Client {
        &self.client
    }

    pub async fn list_models(&self) -> Result<Vec<String>, DriverError> {
        let url = format!("{}/models", self.api_base);
        let res = self
            .client
            .get(&url)
            .header("x-goog-api-key", &self.api_key)
            .timeout(Duration::from_secs(30))
            .send()
            .await
            .map_err(|e| DriverError::UpstreamHttp {
                status: 0,
                message: format!("transport: {e}"),
                retry_after_ms: None,
            })?;
        if !res.status().is_success() {
            return Err(DriverError::UpstreamHttp {
                status: res.status().as_u16(),
                message: res.status().to_string(),
                retry_after_ms: None,
            });
        }
        let val: Value = res.json().await.map_err(|e| DriverError::UpstreamHttp {
            status: 0,
            message: e.to_string(),
            retry_after_ms: None,
        })?;
        let models = val
            .get("models")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter(|m| {
                        m.get("supportedGenerationMethods")
                            .and_then(Value::as_array)
                            .is_some_and(|methods| {
                                methods
                                    .iter()
                                    .any(|x| x.as_str() == Some("generateContent"))
                            })
                    })
                    .filter_map(|m| m.get("name").and_then(Value::as_str))
                    .map(|n| n.strip_prefix("models/").unwrap_or(n).to_string())
                    .filter(|s| !s.is_empty())
                    .collect()
            })
            .unwrap_or_default();
        Ok(models)
    }

    async fn post(
        &self,
        model: &str,
        request: &Value,
        stream: bool,
    ) -> Result<reqwest::Response, DriverError> {
        let verb = if stream {
            "streamGenerateContent?alt=sse"
        } else {
            "generateContent"
        };
        let url = format!("{}/models/{model}:{verb}", self.api_base);
        let res = self
            .client
            .post(&url)
            .header("content-type", "application/json")
            .header("x-goog-api-key", &self.api_key)
            .timeout(Duration::from_millis(self.timeout_ms))
            .json(request)
            .send()
            .await
            .map_err(|e| DriverError::UpstreamHttp {
                status: 0,
                message: format!("transport: {e}"),
                retry_after_ms: None,
            })?;
        if !res.status().is_success() {
            let status = res.status().as_u16();
            let headers = res.headers().clone();
            let err_json: Option<Value> = res.json().await.ok();
            let retry_after = parse_retry_after(err_json.as_ref(), &headers);
            let msg = err_json
                .as_ref()
                .and_then(|j| j.get("error"))
                .and_then(|e| e.get("message"))
                .and_then(Value::as_str)
                .map(ToOwned::to_owned)
                .unwrap_or_else(|| format!("HTTP {status}"));
            return Err(DriverError::UpstreamHttp {
                status,
                message: msg,
                retry_after_ms: retry_after,
            });
        }
        Ok(res)
    }

    pub async fn generate(&self, model: &str, request: &Value) -> Result<Value, DriverError> {
        let res = self.post(model, request, false).await?;
        res.json().await.map_err(|e| DriverError::UpstreamHttp {
            status: 0,
            message: e.to_string(),
            retry_after_ms: None,
        })
    }

    pub async fn stream_chunks<F>(
        &self,
        model: &str,
        request: &Value,
        mut on_chunk: F,
    ) -> Result<(), DriverError>
    where
        F: FnMut(Value),
    {
        let res = self.post(model, request, true).await?;
        let ct = res
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        if !ct.contains("text/event-stream") {
            if let Ok(text) = res.text().await
                && let Ok(parsed) = serde_json::from_str::<Value>(&text)
            {
                if let Value::Array(items) = parsed {
                    for it in items {
                        on_chunk(it);
                    }
                } else {
                    on_chunk(parsed);
                }
            }
            return Ok(());
        }

        let mut stream = res.bytes_stream();
        let mut buf = String::new();
        while let Some(item) = stream.next().await {
            let bytes = item.map_err(|e| DriverError::UpstreamHttp {
                status: 0,
                message: format!("stream transport: {e}"),
                retry_after_ms: None,
            })?;
            buf.push_str(&String::from_utf8_lossy(&bytes));
            while let Some(nl) = buf.find('\n') {
                let line = buf[..nl].trim_end_matches('\r').to_string();
                buf.drain(..=nl);
                if let Some(json_str) = line.strip_prefix("data: ")
                    && let Ok(val) = serde_json::from_str::<Value>(json_str)
                {
                    on_chunk(val);
                }
            }
        }
        if let Some(json_str) = buf.trim_end_matches('\r').strip_prefix("data: ")
            && let Ok(val) = serde_json::from_str::<Value>(json_str)
        {
            on_chunk(val);
        }
        Ok(())
    }
}
