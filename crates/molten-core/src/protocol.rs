use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DownstreamProtocol {
    OpenAiChat,
    OpenAiResponses,
    AnthropicMessages,
}

impl DownstreamProtocol {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::OpenAiChat => "openai-chat",
            Self::OpenAiResponses => "openai-responses",
            Self::AnthropicMessages => "anthropic-messages",
        }
    }
}

pub fn normalize_inbound_request(
    protocol: DownstreamProtocol,
    raw: Value,
) -> Result<Value, String> {
    let Some(obj) = raw.as_object() else {
        return Err("request body must be a JSON object".to_string());
    };
    match protocol {
        DownstreamProtocol::OpenAiChat => Ok(raw),
        DownstreamProtocol::OpenAiResponses => normalize_responses_request(obj),
        DownstreamProtocol::AnthropicMessages => normalize_anthropic_request(obj),
    }
}

fn normalize_responses_request(obj: &Map<String, Value>) -> Result<Value, String> {
    let mut out = Map::new();
    if let Some(m) = obj.get("model") {
        out.insert("model".into(), m.clone());
    }
    if let Some(s) = obj.get("stream") {
        out.insert("stream".into(), s.clone());
    }
    if let Some(t) = obj.get("temperature") {
        out.insert("temperature".into(), t.clone());
    }
    if let Some(tp) = obj.get("top_p") {
        out.insert("top_p".into(), tp.clone());
    }
    if let Some(mt) = obj
        .get("max_output_tokens")
        .or_else(|| obj.get("max_tokens"))
    {
        out.insert("max_tokens".into(), mt.clone());
    }
    if let Some(u) = obj.get("user") {
        out.insert("user".into(), u.clone());
    }
    if let Some(pck) = obj
        .get("prompt_cache_key")
        .or_else(|| obj.get("previous_response_id"))
    {
        out.insert("prompt_cache_key".into(), pck.clone());
    }
    if let Some(eff) = obj
        .get("reasoning")
        .and_then(|r| r.get("effort"))
        .or_else(|| obj.get("reasoning_effort"))
    {
        out.insert("reasoning_effort".into(), eff.clone());
    }

    let mut messages: Vec<Value> = Vec::new();
    if let Some(inst) = obj.get("instructions").and_then(Value::as_str)
        && !inst.is_empty()
    {
        messages.push(json!({ "role": "system", "content": inst }));
    }

    let flush_pending_calls = |pending: &mut Vec<Value>, msgs: &mut Vec<Value>| {
        if !pending.is_empty() {
            let calls = std::mem::take(pending);
            msgs.push(json!({
                "role": "assistant",
                "content": Value::Null,
                "tool_calls": calls,
            }));
        }
    };

    let mut pending_calls: Vec<Value> = Vec::new();
    match obj.get("input") {
        Some(Value::String(s)) => {
            messages.push(json!({ "role": "user", "content": s }));
        }
        Some(Value::Array(items)) => {
            for item in items {
                let Some(it) = item.as_object() else {
                    if let Some(s) = item.as_str() {
                        flush_pending_calls(&mut pending_calls, &mut messages);
                        messages.push(json!({ "role": "user", "content": s }));
                    }
                    continue;
                };
                let ty = it.get("type").and_then(Value::as_str).unwrap_or("");
                match ty {
                    "function_call" => {
                        let call_id = it
                            .get("call_id")
                            .or_else(|| it.get("id"))
                            .and_then(Value::as_str)
                            .unwrap_or("call_0");
                        let name = it.get("name").and_then(Value::as_str).unwrap_or("");
                        let args = it
                            .get("arguments")
                            .map(|a| {
                                a.as_str()
                                    .map(ToOwned::to_owned)
                                    .unwrap_or_else(|| a.to_string())
                            })
                            .unwrap_or_else(|| "{}".to_string());
                        pending_calls.push(json!({
                            "id": call_id,
                            "type": "function",
                            "function": { "name": name, "arguments": args }
                        }));
                    }
                    "function_call_output" => {
                        flush_pending_calls(&mut pending_calls, &mut messages);
                        let call_id = it
                            .get("call_id")
                            .or_else(|| it.get("tool_call_id"))
                            .and_then(Value::as_str)
                            .unwrap_or("call_0");
                        let out_text = match it.get("output") {
                            Some(Value::String(s)) => s.clone(),
                            Some(other) => other.to_string(),
                            None => String::new(),
                        };
                        messages.push(json!({
                            "role": "tool",
                            "tool_call_id": call_id,
                            "content": out_text,
                        }));
                    }
                    _ => {
                        flush_pending_calls(&mut pending_calls, &mut messages);
                        let role = it.get("role").and_then(Value::as_str).unwrap_or("user");
                        let content = convert_responses_content(it.get("content"));
                        messages.push(json!({ "role": role, "content": content }));
                    }
                }
            }
            flush_pending_calls(&mut pending_calls, &mut messages);
        }
        None => {
            if let Some(msgs) = obj.get("messages").and_then(Value::as_array) {
                messages.extend(msgs.iter().cloned());
            }
        }
        _ => return Err("invalid input field in Responses API request".to_string()),
    }
    out.insert("messages".into(), Value::Array(messages));

    if let Some(tools_arr) = obj.get("tools").and_then(Value::as_array) {
        let mut mapped_tools = Vec::new();
        for t in tools_arr {
            let Some(tobj) = t.as_object() else { continue };
            if tobj.get("type").and_then(Value::as_str) == Some("function") {
                if tobj.contains_key("function") {
                    mapped_tools.push(t.clone());
                } else if let Some(name) = tobj.get("name").and_then(Value::as_str) {
                    mapped_tools.push(json!({
                        "type": "function",
                        "function": {
                            "name": name,
                            "description": tobj.get("description").and_then(Value::as_str).unwrap_or(""),
                            "parameters": tobj.get("parameters").cloned().unwrap_or_else(|| json!({"type":"object","properties":{}})),
                        }
                    }));
                }
            }
        }
        out.insert("tools".into(), Value::Array(mapped_tools));
    }

    if let Some(tc) = obj.get("tool_choice") {
        let mapped_tc = match tc {
            Value::String(_) => tc.clone(),
            Value::Object(m) => {
                if m.get("type").and_then(Value::as_str) == Some("function")
                    && !m.contains_key("function")
                    && let Some(name) = m.get("name").and_then(Value::as_str)
                {
                    json!({ "type": "function", "function": { "name": name } })
                } else {
                    tc.clone()
                }
            }
            _ => tc.clone(),
        };
        out.insert("tool_choice".into(), mapped_tc);
    }

    Ok(Value::Object(out))
}

fn convert_responses_content(content: Option<&Value>) -> Value {
    let Some(val) = content else {
        return Value::String(String::new());
    };
    if let Some(s) = val.as_str() {
        return Value::String(s.to_string());
    }
    let Some(arr) = val.as_array() else {
        return Value::String(String::new());
    };
    let mut parts = Vec::new();
    for p in arr {
        let Some(po) = p.as_object() else { continue };
        let ty = po.get("type").and_then(Value::as_str).unwrap_or("");
        match ty {
            "input_text" | "output_text" | "text" => {
                if let Some(t) = po.get("text").and_then(Value::as_str) {
                    parts.push(json!({ "type": "text", "text": t }));
                }
            }
            "input_image" | "image_url" => {
                if let Some(u) = po.get("image_url") {
                    let url_val = if u.is_string() {
                        json!({ "url": u })
                    } else {
                        u.clone()
                    };
                    parts.push(json!({ "type": "image_url", "image_url": url_val }));
                }
            }
            _ => parts.push(p.clone()),
        }
    }
    Value::Array(parts)
}

fn normalize_anthropic_request(obj: &Map<String, Value>) -> Result<Value, String> {
    let mut out = Map::new();
    if let Some(m) = obj.get("model") {
        out.insert("model".into(), m.clone());
    }
    if let Some(s) = obj.get("stream") {
        out.insert("stream".into(), s.clone());
    }
    if let Some(mt) = obj.get("max_tokens") {
        out.insert("max_tokens".into(), mt.clone());
    }
    if let Some(t) = obj.get("temperature") {
        out.insert("temperature".into(), t.clone());
    }
    if let Some(tp) = obj.get("top_p") {
        out.insert("top_p".into(), tp.clone());
    }
    if let Some(stop) = obj.get("stop_sequences") {
        out.insert("stop".into(), stop.clone());
    }
    if let Some(uid) = obj
        .get("metadata")
        .and_then(|m| m.get("user_id"))
        .and_then(Value::as_str)
    {
        out.insert("user".into(), json!(uid));
    }
    if let Some(thinking) = obj.get("thinking").and_then(Value::as_object) {
        let ty = thinking.get("type").and_then(Value::as_str).unwrap_or("");
        if ty == "disabled" {
            out.insert("reasoning_effort".into(), json!("none"));
        } else if let Some(budget) = thinking.get("budget_tokens").and_then(Value::as_u64) {
            let eff = if budget >= 32_000 {
                "xhigh"
            } else if budget >= 16_000 {
                "high"
            } else if budget >= 4_000 {
                "medium"
            } else {
                "low"
            };
            out.insert("reasoning_effort".into(), json!(eff));
        }
    }

    let mut messages: Vec<Value> = Vec::new();
    if let Some(sys) = obj.get("system") {
        let sys_text = match sys {
            Value::String(s) => s.clone(),
            Value::Array(blocks) => blocks
                .iter()
                .filter_map(|b| b.get("text").and_then(Value::as_str))
                .collect::<Vec<_>>()
                .join("\n\n"),
            _ => String::new(),
        };
        if !sys_text.is_empty() {
            messages.push(json!({ "role": "system", "content": sys_text }));
        }
    }

    if let Some(in_msgs) = obj.get("messages").and_then(Value::as_array) {
        for msg in in_msgs {
            let Some(mo) = msg.as_object() else { continue };
            let role = mo.get("role").and_then(Value::as_str).unwrap_or("user");
            match (role, mo.get("content")) {
                (_, Some(Value::String(s))) => {
                    messages.push(json!({ "role": role, "content": s }));
                }
                ("assistant", Some(Value::Array(blocks))) => {
                    let mut text_parts = Vec::new();
                    let mut thought_parts = Vec::new();
                    let mut tool_calls = Vec::new();
                    for b in blocks {
                        let Some(bo) = b.as_object() else { continue };
                        match bo.get("type").and_then(Value::as_str).unwrap_or("") {
                            "text" => {
                                if let Some(t) = bo.get("text").and_then(Value::as_str) {
                                    text_parts.push(t);
                                }
                            }
                            "thinking" => {
                                if let Some(t) = bo.get("thinking").and_then(Value::as_str) {
                                    thought_parts.push(t);
                                }
                            }
                            "tool_use" => {
                                let id = bo.get("id").and_then(Value::as_str).unwrap_or("toolu_0");
                                let name = bo.get("name").and_then(Value::as_str).unwrap_or("");
                                let input = bo
                                    .get("input")
                                    .map(Value::to_string)
                                    .unwrap_or_else(|| "{}".to_string());
                                tool_calls.push(json!({
                                    "id": id,
                                    "type": "function",
                                    "function": { "name": name, "arguments": input }
                                }));
                            }
                            _ => {}
                        }
                    }
                    let joined_text = text_parts.join("\n");
                    let mut m = Map::new();
                    m.insert("role".into(), json!("assistant"));
                    m.insert(
                        "content".into(),
                        if joined_text.is_empty() && !tool_calls.is_empty() {
                            Value::Null
                        } else {
                            json!(joined_text)
                        },
                    );
                    if !thought_parts.is_empty() {
                        m.insert("reasoning_content".into(), json!(thought_parts.join("\n")));
                    }
                    if !tool_calls.is_empty() {
                        m.insert("tool_calls".into(), Value::Array(tool_calls));
                    }
                    messages.push(Value::Object(m));
                }
                ("user", Some(Value::Array(blocks))) => {
                    let mut user_parts = Vec::new();
                    let mut synthetic_images = Vec::new();
                    for b in blocks {
                        let Some(bo) = b.as_object() else { continue };
                        match bo.get("type").and_then(Value::as_str).unwrap_or("") {
                            "tool_result" => {
                                if !user_parts.is_empty() {
                                    let parts = std::mem::take(&mut user_parts);
                                    messages.push(json!({ "role": "user", "content": parts }));
                                }
                                let tool_use_id = bo
                                    .get("tool_use_id")
                                    .and_then(Value::as_str)
                                    .unwrap_or("toolu_0");
                                let is_error =
                                    bo.get("is_error").and_then(Value::as_bool) == Some(true);
                                let mut tr_texts = Vec::new();
                                match bo.get("content") {
                                    Some(Value::String(s)) => tr_texts.push(s.clone()),
                                    Some(Value::Array(inner)) => {
                                        for ib in inner {
                                            let ity = ib
                                                .get("type")
                                                .and_then(Value::as_str)
                                                .unwrap_or("");
                                            if ity == "text"
                                                && let Some(t) =
                                                    ib.get("text").and_then(Value::as_str)
                                            {
                                                tr_texts.push(t.to_string());
                                            } else if ity == "image"
                                                && let Some(img_part) =
                                                    anthropic_image_to_openai(ib)
                                            {
                                                synthetic_images.push(img_part);
                                            }
                                        }
                                    }
                                    _ => {}
                                }
                                messages.push(json!({
                                    "role": "tool",
                                    "tool_call_id": tool_use_id,
                                    "content": tr_texts.join("\n"),
                                    "is_error": is_error,
                                }));
                            }
                            "text" => {
                                if let Some(t) = bo.get("text").and_then(Value::as_str) {
                                    user_parts.push(json!({ "type": "text", "text": t }));
                                }
                            }
                            "image" => {
                                if let Some(img_part) = anthropic_image_to_openai(b) {
                                    user_parts.push(img_part);
                                }
                            }
                            _ => {}
                        }
                    }
                    if !synthetic_images.is_empty() {
                        let mut synth = vec![
                            json!({ "type": "text", "text": "Attached image(s) from tool result:" }),
                        ];
                        synth.extend(synthetic_images);
                        messages.push(json!({ "role": "user", "content": synth }));
                    }
                    if !user_parts.is_empty() {
                        messages.push(json!({ "role": "user", "content": user_parts }));
                    }
                }
                _ => {}
            }
        }
    }
    out.insert("messages".into(), Value::Array(messages));

    if let Some(tools_arr) = obj.get("tools").and_then(Value::as_array) {
        let mut mapped = Vec::new();
        for t in tools_arr {
            let Some(to) = t.as_object() else { continue };
            let Some(name) = to.get("name").and_then(Value::as_str) else {
                continue;
            };
            mapped.push(json!({
                "type": "function",
                "function": {
                    "name": name,
                    "description": to.get("description").and_then(Value::as_str).unwrap_or(""),
                    "parameters": to.get("input_schema").cloned().unwrap_or_else(|| json!({"type":"object","properties":{}})),
                }
            }));
        }
        out.insert("tools".into(), Value::Array(mapped));
    }

    if let Some(tc) = obj.get("tool_choice").and_then(Value::as_object) {
        match tc.get("type").and_then(Value::as_str).unwrap_or("") {
            "none" => {
                out.insert("tool_choice".into(), json!("none"));
            }
            "auto" => {
                out.insert("tool_choice".into(), json!("auto"));
            }
            "any" => {
                out.insert("tool_choice".into(), json!("required"));
            }
            "tool" => {
                if let Some(name) = tc.get("name").and_then(Value::as_str) {
                    out.insert(
                        "tool_choice".into(),
                        json!({ "type": "function", "function": { "name": name } }),
                    );
                }
            }
            _ => {}
        }
    }

    Ok(Value::Object(out))
}

fn anthropic_image_to_openai(block: &Value) -> Option<Value> {
    let src = block.get("source")?;
    match src.get("type").and_then(Value::as_str)? {
        "base64" => {
            let mime = src
                .get("media_type")
                .and_then(Value::as_str)
                .unwrap_or("image/png");
            let data = src.get("data").and_then(Value::as_str)?;
            Some(json!({
                "type": "image_url",
                "image_url": { "url": format!("data:{mime};base64,{data}") }
            }))
        }
        "url" => {
            let url = src.get("url").and_then(Value::as_str)?;
            Some(json!({
                "type": "image_url",
                "image_url": { "url": url }
            }))
        }
        _ => None,
    }
}

pub fn format_error_body(
    protocol: DownstreamProtocol,
    status: u16,
    code: &str,
    message: &str,
) -> Value {
    let err_type = if !code.is_empty() {
        code
    } else if status >= 500 {
        "api_error"
    } else if status == 429 {
        "rate_limit_error"
    } else {
        "invalid_request_error"
    };
    match protocol {
        DownstreamProtocol::AnthropicMessages => json!({
            "type": "error",
            "error": {
                "type": err_type,
                "message": message,
            }
        }),
        DownstreamProtocol::OpenAiChat | DownstreamProtocol::OpenAiResponses => json!({
            "error": {
                "code": err_type,
                "message": message,
                "type": err_type,
            }
        }),
    }
}

fn extract_usage_counts(usage: &Value) -> (u64, u64, u64, u64) {
    let prompt = usage
        .get("prompt_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let completion = usage
        .get("completion_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let cached = usage
        .get("prompt_tokens_details")
        .and_then(|d| d.get("cached_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let reasoning = usage
        .get("completion_tokens_details")
        .and_then(|d| d.get("reasoning_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    (prompt, completion, cached, reasoning)
}

pub fn format_non_stream_reply(
    protocol: DownstreamProtocol,
    rid: &str,
    created: i64,
    model: &str,
    text: &str,
    reasoning: Option<&str>,
    usage: &Value,
) -> Value {
    match protocol {
        DownstreamProtocol::OpenAiChat => {
            let mut msg = Map::new();
            msg.insert("role".into(), json!("assistant"));
            msg.insert("content".into(), json!(text));
            if let Some(r) = reasoning.filter(|s| !s.is_empty()) {
                msg.insert("reasoning_content".into(), json!(r));
            }
            json!({
                "id": format!("chatcmpl-{rid}"),
                "object": "chat.completion",
                "created": created,
                "model": model,
                "choices": [{
                    "index": 0,
                    "message": Value::Object(msg),
                    "finish_reason": "stop",
                }],
                "usage": usage,
            })
        }
        DownstreamProtocol::OpenAiResponses => {
            let (prompt, completion, cached, reasoning_toks) = extract_usage_counts(usage);
            let mut output = Vec::new();
            if let Some(r) = reasoning.filter(|s| !s.is_empty()) {
                output.push(json!({
                    "id": format!("rs_{rid}"),
                    "type": "reasoning",
                    "summary": [{ "type": "summary_text", "text": r }],
                }));
            }
            output.push(json!({
                "id": format!("msg_{rid}"),
                "type": "message",
                "status": "completed",
                "role": "assistant",
                "content": [{
                    "type": "output_text",
                    "text": text,
                    "annotations": [],
                }],
            }));
            json!({
                "id": format!("resp_{rid}"),
                "object": "response",
                "created_at": created,
                "status": "completed",
                "model": model,
                "output": output,
                "output_text": text,
                "usage": {
                    "input_tokens": prompt,
                    "input_tokens_details": { "cached_tokens": cached },
                    "output_tokens": completion,
                    "output_tokens_details": { "reasoning_tokens": reasoning_toks },
                    "total_tokens": prompt + completion,
                }
            })
        }
        DownstreamProtocol::AnthropicMessages => {
            let (prompt, completion, cached, _) = extract_usage_counts(usage);
            let mut content = Vec::new();
            if let Some(r) = reasoning.filter(|s| !s.is_empty()) {
                content.push(json!({ "type": "thinking", "thinking": r }));
            }
            content.push(json!({ "type": "text", "text": text }));
            json!({
                "id": format!("msg_{rid}"),
                "type": "message",
                "role": "assistant",
                "model": model,
                "content": content,
                "stop_reason": "end_turn",
                "stop_sequence": Value::Null,
                "usage": {
                    "input_tokens": prompt.saturating_sub(cached),
                    "cache_creation_input_tokens": 0,
                    "cache_read_input_tokens": cached,
                    "output_tokens": completion,
                }
            })
        }
    }
}

pub fn format_non_stream_tool_calls(
    protocol: DownstreamProtocol,
    rid: &str,
    created: i64,
    model: &str,
    tool_calls: &[Value],
    reasoning: Option<&str>,
    usage: &Value,
) -> Value {
    match protocol {
        DownstreamProtocol::OpenAiChat => json!({
            "id": format!("chatcmpl-{rid}"),
            "object": "chat.completion",
            "created": created,
            "model": model,
            "choices": [{
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": Value::Null,
                    "tool_calls": tool_calls,
                },
                "finish_reason": "tool_calls",
            }],
            "usage": usage,
        }),
        DownstreamProtocol::OpenAiResponses => {
            let (prompt, completion, cached, reasoning_toks) = extract_usage_counts(usage);
            let mut output = Vec::new();
            if let Some(r) = reasoning.filter(|s| !s.is_empty()) {
                output.push(json!({
                    "id": format!("rs_{rid}"),
                    "type": "reasoning",
                    "summary": [{ "type": "summary_text", "text": r }],
                }));
            }
            for (idx, tc) in tool_calls.iter().enumerate() {
                let call_id = tc.get("id").and_then(Value::as_str).unwrap_or("call_0");
                let name = tc
                    .get("function")
                    .and_then(|f| f.get("name"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let args = tc
                    .get("function")
                    .and_then(|f| f.get("arguments"))
                    .and_then(Value::as_str)
                    .unwrap_or("{}");
                output.push(json!({
                    "id": format!("fc_{rid}_{idx}"),
                    "type": "function_call",
                    "status": "completed",
                    "call_id": call_id,
                    "name": name,
                    "arguments": args,
                }));
            }
            json!({
                "id": format!("resp_{rid}"),
                "object": "response",
                "created_at": created,
                "status": "completed",
                "model": model,
                "output": output,
                "usage": {
                    "input_tokens": prompt,
                    "input_tokens_details": { "cached_tokens": cached },
                    "output_tokens": completion,
                    "output_tokens_details": { "reasoning_tokens": reasoning_toks },
                    "total_tokens": prompt + completion,
                }
            })
        }
        DownstreamProtocol::AnthropicMessages => {
            let (prompt, completion, cached, _) = extract_usage_counts(usage);
            let mut content = Vec::new();
            if let Some(r) = reasoning.filter(|s| !s.is_empty()) {
                content.push(json!({ "type": "thinking", "thinking": r }));
            }
            for tc in tool_calls {
                let id = tc.get("id").and_then(Value::as_str).unwrap_or("toolu_0");
                let name = tc
                    .get("function")
                    .and_then(|f| f.get("name"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let args_str = tc
                    .get("function")
                    .and_then(|f| f.get("arguments"))
                    .and_then(Value::as_str)
                    .unwrap_or("{}");
                let input = serde_json::from_str::<Value>(args_str).unwrap_or_else(|_| json!({}));
                content.push(json!({
                    "type": "tool_use",
                    "id": id,
                    "name": name,
                    "input": input,
                }));
            }
            json!({
                "id": format!("msg_{rid}"),
                "type": "message",
                "role": "assistant",
                "model": model,
                "content": content,
                "stop_reason": "tool_use",
                "stop_sequence": Value::Null,
                "usage": {
                    "input_tokens": prompt.saturating_sub(cached),
                    "cache_creation_input_tokens": 0,
                    "cache_read_input_tokens": cached,
                    "output_tokens": completion,
                }
            })
        }
    }
}

#[derive(Debug)]
pub struct ProtocolStreamEncoder {
    protocol: DownstreamProtocol,
    rid: String,
    created: i64,
    model: String,
    opened: bool,
    anthropic_block_kind: Option<&'static str>,
    anthropic_next_idx: usize,
    responses_msg_opened: bool,
    accumulated_text: String,
}

impl ProtocolStreamEncoder {
    pub fn new(protocol: DownstreamProtocol, rid: &str, created: i64, model: &str) -> Self {
        Self {
            protocol,
            rid: rid.to_string(),
            created,
            model: model.to_string(),
            opened: false,
            anthropic_block_kind: None,
            anthropic_next_idx: 0,
            responses_msg_opened: false,
            accumulated_text: String::new(),
        }
    }

    fn ensure_open(&mut self, out: &mut String) {
        if self.opened {
            return;
        }
        self.opened = true;
        match self.protocol {
            DownstreamProtocol::OpenAiChat => {
                let head = json!({
                    "id": format!("chatcmpl-{}", self.rid),
                    "object": "chat.completion.chunk",
                    "created": self.created,
                    "model": self.model,
                    "choices": [{
                        "index": 0,
                        "delta": { "role": "assistant" },
                        "finish_reason": Value::Null,
                    }]
                });
                out.push_str(&format!("data: {head}\n\n"));
            }
            DownstreamProtocol::OpenAiResponses => {
                let ev = json!({
                    "type": "response.created",
                    "response": {
                        "id": format!("resp_{}", self.rid),
                        "object": "response",
                        "created_at": self.created,
                        "status": "in_progress",
                        "model": self.model,
                        "output": [],
                    }
                });
                out.push_str(&format!("event: response.created\ndata: {ev}\n\n"));
            }
            DownstreamProtocol::AnthropicMessages => {
                let ev = json!({
                    "type": "message_start",
                    "message": {
                        "id": format!("msg_{}", self.rid),
                        "type": "message",
                        "role": "assistant",
                        "model": self.model,
                        "content": [],
                        "stop_reason": Value::Null,
                        "stop_sequence": Value::Null,
                        "usage": { "input_tokens": 0, "output_tokens": 0 }
                    }
                });
                out.push_str(&format!("event: message_start\ndata: {ev}\n\n"));
            }
        }
    }

    fn anthropic_switch_block(&mut self, target: &'static str, out: &mut String) {
        if self.anthropic_block_kind == Some(target) {
            return;
        }
        if self.anthropic_block_kind.is_some() {
            let stop_idx = self.anthropic_next_idx - 1;
            let stop_ev = json!({ "type": "content_block_stop", "index": stop_idx });
            out.push_str(&format!("event: content_block_stop\ndata: {stop_ev}\n\n"));
        }
        let idx = self.anthropic_next_idx;
        self.anthropic_next_idx += 1;
        self.anthropic_block_kind = Some(target);
        let block = if target == "thinking" {
            json!({ "type": "thinking", "thinking": "" })
        } else {
            json!({ "type": "text", "text": "" })
        };
        let start_ev = json!({
            "type": "content_block_start",
            "index": idx,
            "content_block": block,
        });
        out.push_str(&format!("event: content_block_start\ndata: {start_ev}\n\n"));
    }

    pub fn encode_keepalive(&mut self) -> String {
        let mut out = String::new();
        self.ensure_open(&mut out);
        match self.protocol {
            DownstreamProtocol::OpenAiChat => {
                let chunk = json!({
                    "id": format!("chatcmpl-{}", self.rid),
                    "object": "chat.completion.chunk",
                    "created": self.created,
                    "model": self.model,
                    "choices": [{
                        "index": 0,
                        "delta": {},
                        "finish_reason": Value::Null,
                    }]
                });
                out.push_str(&format!("data: {chunk}\n\n"));
            }
            DownstreamProtocol::AnthropicMessages => {
                out.push_str("event: ping\ndata: {\"type\":\"ping\"}\n\n");
            }
            DownstreamProtocol::OpenAiResponses => {
                let ev = json!({
                    "type": "response.in_progress",
                    "response": {
                        "id": format!("resp_{}", self.rid),
                        "object": "response",
                        "created_at": self.created,
                        "status": "in_progress",
                        "model": self.model,
                        "output": [],
                    }
                });
                out.push_str(&format!("event: response.in_progress\ndata: {ev}\n\n"));
            }
        }
        out
    }

    // Emits one minimal whitespace reasoning delta to satisfy clients whose first-payload timer only clears on non-empty semantic blocks.
    pub fn encode_first_payload_keepalive(&mut self) -> String {
        self.encode_reasoning(" ")
    }

    pub fn encode_sse_error(&self, status: u16, code: &str, message: &str) -> String {
        match self.protocol {
            DownstreamProtocol::OpenAiChat => {
                let body = format_error_body(self.protocol, status, code, message);
                format!("data: {body}\n\ndata: [DONE]\n\n")
            }
            DownstreamProtocol::AnthropicMessages => {
                let body = format_error_body(self.protocol, status, code, message);
                format!("event: error\ndata: {body}\n\n")
            }
            DownstreamProtocol::OpenAiResponses => {
                let err_code = if !code.is_empty() {
                    code
                } else if status >= 500 {
                    "api_error"
                } else if status == 429 {
                    "rate_limit_error"
                } else {
                    "invalid_request_error"
                };
                let ev = json!({
                    "type": "error",
                    "code": err_code,
                    "message": message,
                });
                format!("event: error\ndata: {ev}\n\n")
            }
        }
    }

    pub fn encode_reasoning(&mut self, reasoning: &str) -> String {
        if reasoning.is_empty() {
            return String::new();
        }
        let mut out = String::new();
        self.ensure_open(&mut out);
        match self.protocol {
            DownstreamProtocol::OpenAiChat => {
                let chunk = json!({
                    "id": format!("chatcmpl-{}", self.rid),
                    "object": "chat.completion.chunk",
                    "created": self.created,
                    "model": self.model,
                    "choices": [{
                        "index": 0,
                        "delta": { "reasoning_content": reasoning },
                        "finish_reason": Value::Null,
                    }]
                });
                out.push_str(&format!("data: {chunk}\n\n"));
            }
            DownstreamProtocol::OpenAiResponses => {
                let ev = json!({
                    "type": "response.reasoning_summary_text.delta",
                    "item_id": format!("rs_{}", self.rid),
                    "output_index": 0,
                    "summary_index": 0,
                    "delta": reasoning,
                });
                out.push_str(&format!(
                    "event: response.reasoning_summary_text.delta\ndata: {ev}\n\n"
                ));
            }
            DownstreamProtocol::AnthropicMessages => {
                self.anthropic_switch_block("thinking", &mut out);
                let idx = self.anthropic_next_idx - 1;
                let ev = json!({
                    "type": "content_block_delta",
                    "index": idx,
                    "delta": { "type": "thinking_delta", "thinking": reasoning }
                });
                out.push_str(&format!("event: content_block_delta\ndata: {ev}\n\n"));
            }
        }
        out
    }

    pub fn encode_text(&mut self, text: &str) -> String {
        if text.is_empty() {
            return String::new();
        }
        let mut out = String::new();
        self.ensure_open(&mut out);
        self.accumulated_text.push_str(text);
        match self.protocol {
            DownstreamProtocol::OpenAiChat => {
                let chunk = json!({
                    "id": format!("chatcmpl-{}", self.rid),
                    "object": "chat.completion.chunk",
                    "created": self.created,
                    "model": self.model,
                    "choices": [{
                        "index": 0,
                        "delta": { "content": text },
                        "finish_reason": Value::Null,
                    }]
                });
                out.push_str(&format!("data: {chunk}\n\n"));
            }
            DownstreamProtocol::OpenAiResponses => {
                if !self.responses_msg_opened {
                    self.responses_msg_opened = true;
                    let added = json!({
                        "type": "response.output_item.added",
                        "output_index": 0,
                        "item": {
                            "id": format!("msg_{}", self.rid),
                            "type": "message",
                            "status": "in_progress",
                            "role": "assistant",
                            "content": [],
                        }
                    });
                    out.push_str(&format!(
                        "event: response.output_item.added\ndata: {added}\n\n"
                    ));
                }
                let ev = json!({
                    "type": "response.output_text.delta",
                    "item_id": format!("msg_{}", self.rid),
                    "output_index": 0,
                    "content_index": 0,
                    "delta": text,
                });
                out.push_str(&format!(
                    "event: response.output_text.delta\ndata: {ev}\n\n"
                ));
            }
            DownstreamProtocol::AnthropicMessages => {
                self.anthropic_switch_block("text", &mut out);
                let idx = self.anthropic_next_idx - 1;
                let ev = json!({
                    "type": "content_block_delta",
                    "index": idx,
                    "delta": { "type": "text_delta", "text": text }
                });
                out.push_str(&format!("event: content_block_delta\ndata: {ev}\n\n"));
            }
        }
        out
    }

    pub fn encode_finish_stop(&mut self, usage: &Value) -> String {
        let mut out = String::new();
        self.ensure_open(&mut out);
        match self.protocol {
            DownstreamProtocol::OpenAiChat => {
                let chunk = json!({
                    "id": format!("chatcmpl-{}", self.rid),
                    "object": "chat.completion.chunk",
                    "created": self.created,
                    "model": self.model,
                    "choices": [{
                        "index": 0,
                        "delta": {},
                        "finish_reason": "stop",
                    }],
                    "usage": usage,
                });
                out.push_str(&format!("data: {chunk}\n\ndata: [DONE]\n\n"));
            }
            DownstreamProtocol::OpenAiResponses => {
                let completed_resp = format_non_stream_reply(
                    DownstreamProtocol::OpenAiResponses,
                    &self.rid,
                    self.created,
                    &self.model,
                    &self.accumulated_text,
                    None,
                    usage,
                );
                let ev = json!({
                    "type": "response.completed",
                    "response": completed_resp,
                });
                out.push_str(&format!("event: response.completed\ndata: {ev}\n\n"));
            }
            DownstreamProtocol::AnthropicMessages => {
                if self.anthropic_block_kind.is_none() {
                    self.anthropic_switch_block("text", &mut out);
                }
                if self.anthropic_block_kind.is_some() {
                    let stop_idx = self.anthropic_next_idx - 1;
                    let stop_ev = json!({ "type": "content_block_stop", "index": stop_idx });
                    out.push_str(&format!("event: content_block_stop\ndata: {stop_ev}\n\n"));
                    self.anthropic_block_kind = None;
                }
                let (prompt, completion, cached, _) = extract_usage_counts(usage);
                let delta_ev = json!({
                    "type": "message_delta",
                    "delta": { "stop_reason": "end_turn", "stop_sequence": Value::Null },
                    "usage": {
                        "input_tokens": prompt.saturating_sub(cached),
                        "cache_read_input_tokens": cached,
                        "output_tokens": completion,
                    }
                });
                out.push_str(&format!(
                    "event: message_delta\ndata: {delta_ev}\n\nevent: message_stop\ndata: {{\"type\":\"message_stop\"}}\n\n"
                ));
            }
        }
        out
    }

    pub fn encode_tool_calls(&mut self, tool_calls: &[Value], usage: &Value) -> String {
        let mut out = String::new();
        self.ensure_open(&mut out);
        match self.protocol {
            DownstreamProtocol::OpenAiChat => {
                let c1 = json!({
                    "id": format!("chatcmpl-{}", self.rid),
                    "object": "chat.completion.chunk",
                    "created": self.created,
                    "model": self.model,
                    "choices": [{
                        "index": 0,
                        "delta": { "tool_calls": tool_calls },
                        "finish_reason": Value::Null,
                    }]
                });
                let c2 = json!({
                    "id": format!("chatcmpl-{}", self.rid),
                    "object": "chat.completion.chunk",
                    "created": self.created,
                    "model": self.model,
                    "choices": [{
                        "index": 0,
                        "delta": {},
                        "finish_reason": "tool_calls",
                    }],
                    "usage": usage,
                });
                out.push_str(&format!("data: {c1}\n\ndata: {c2}\n\ndata: [DONE]\n\n"));
            }
            DownstreamProtocol::OpenAiResponses => {
                for (idx, tc) in tool_calls.iter().enumerate() {
                    let call_id = tc.get("id").and_then(Value::as_str).unwrap_or("call_0");
                    let name = tc
                        .get("function")
                        .and_then(|f| f.get("name"))
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let args = tc
                        .get("function")
                        .and_then(|f| f.get("arguments"))
                        .and_then(Value::as_str)
                        .unwrap_or("{}");
                    let item_id = format!("fc_{}_{idx}", self.rid);
                    let added = json!({
                        "type": "response.output_item.added",
                        "output_index": idx,
                        "item": {
                            "id": item_id,
                            "type": "function_call",
                            "status": "in_progress",
                            "call_id": call_id,
                            "name": name,
                            "arguments": "",
                        }
                    });
                    let delta = json!({
                        "type": "response.function_call_arguments.delta",
                        "item_id": item_id,
                        "output_index": idx,
                        "delta": args,
                    });
                    let done = json!({
                        "type": "response.output_item.done",
                        "output_index": idx,
                        "item": {
                            "id": item_id,
                            "type": "function_call",
                            "status": "completed",
                            "call_id": call_id,
                            "name": name,
                            "arguments": args,
                        }
                    });
                    out.push_str(&format!(
                        "event: response.output_item.added\ndata: {added}\n\nevent: response.function_call_arguments.delta\ndata: {delta}\n\nevent: response.output_item.done\ndata: {done}\n\n"
                    ));
                }
                let completed_resp = format_non_stream_tool_calls(
                    DownstreamProtocol::OpenAiResponses,
                    &self.rid,
                    self.created,
                    &self.model,
                    tool_calls,
                    None,
                    usage,
                );
                let ev = json!({
                    "type": "response.completed",
                    "response": completed_resp,
                });
                out.push_str(&format!("event: response.completed\ndata: {ev}\n\n"));
            }
            DownstreamProtocol::AnthropicMessages => {
                if self.anthropic_block_kind.is_some() {
                    let stop_idx = self.anthropic_next_idx - 1;
                    let stop_ev = json!({ "type": "content_block_stop", "index": stop_idx });
                    out.push_str(&format!("event: content_block_stop\ndata: {stop_ev}\n\n"));
                    self.anthropic_block_kind = None;
                }
                for tc in tool_calls {
                    let idx = self.anthropic_next_idx;
                    self.anthropic_next_idx += 1;
                    let id = tc.get("id").and_then(Value::as_str).unwrap_or("toolu_0");
                    let name = tc
                        .get("function")
                        .and_then(|f| f.get("name"))
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let args_str = tc
                        .get("function")
                        .and_then(|f| f.get("arguments"))
                        .and_then(Value::as_str)
                        .unwrap_or("{}");
                    let start_ev = json!({
                        "type": "content_block_start",
                        "index": idx,
                        "content_block": {
                            "type": "tool_use",
                            "id": id,
                            "name": name,
                            "input": {},
                        }
                    });
                    let delta_ev = json!({
                        "type": "content_block_delta",
                        "index": idx,
                        "delta": { "type": "input_json_delta", "partial_json": args_str }
                    });
                    let stop_ev = json!({ "type": "content_block_stop", "index": idx });
                    out.push_str(&format!(
                        "event: content_block_start\ndata: {start_ev}\n\nevent: content_block_delta\ndata: {delta_ev}\n\nevent: content_block_stop\ndata: {stop_ev}\n\n"
                    ));
                }
                let (prompt, completion, cached, _) = extract_usage_counts(usage);
                let msg_delta = json!({
                    "type": "message_delta",
                    "delta": { "stop_reason": "tool_use", "stop_sequence": Value::Null },
                    "usage": {
                        "input_tokens": prompt.saturating_sub(cached),
                        "cache_read_input_tokens": cached,
                        "output_tokens": completion,
                    }
                });
                out.push_str(&format!(
                    "event: message_delta\ndata: {msg_delta}\n\nevent: message_stop\ndata: {{\"type\":\"message_stop\"}}\n\n"
                ));
            }
        }
        out
    }
}
