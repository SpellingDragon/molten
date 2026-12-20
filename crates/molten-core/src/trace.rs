use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::Utc;
use regex::{Captures, Regex};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::config::AcpDriverConfig;
use crate::store::{now_ms, write_bytes_atomic_0600};

static SENSITIVE_HEADER_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)^(?:authorization|proxy-authorization|x-api-key|api-key|cookie|set-cookie|x-bridge-mcp-token|x-molten-mcp-token)$")
        .expect("valid sensitive header regex")
});
static DATA_URL_B64_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)data:([a-zA-Z0-9.+/-]+);base64,([A-Za-z0-9+/=_-]+)")
        .expect("valid data url regex")
});
static BEARER_TOKEN_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"(?i)\b(Bearer\s+)([^\s"',;]+)"#).expect("valid bearer regex"));
static SK_TOKEN_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\bsk-[A-Za-z0-9_-]{12,}\b").expect("valid sk regex"));
static AIZA_TOKEN_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\bAIza[0-9A-Za-z_-]{20,}\b").expect("valid aiza regex"));
static TRACE_FILE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^trace-.*\.json$").expect("valid trace file regex"));

static TRACE_SEQ: AtomicU64 = AtomicU64::new(0);

fn sha12(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    let hex_str = hex::encode(hasher.finalize());
    hex_str[..12].to_string()
}

pub fn redact_string(value: &str) -> String {
    let s1 = DATA_URL_B64_RE.replace_all(value, |caps: &Captures| {
        let mime = &caps[1];
        let b64 = &caps[2];
        format!(
            "[REDACTED_DATA_URL mime={mime} b64_len={} sha256={}]",
            b64.len(),
            sha12(b64.as_bytes())
        )
    });
    let s2 = BEARER_TOKEN_RE.replace_all(&s1, |caps: &Captures| {
        if caps[2].starts_with("[REDACTED_") {
            caps[0].to_string()
        } else {
            format!("{}[REDACTED_TOKEN]", &caps[1])
        }
    });
    let s3 = SK_TOKEN_RE.replace_all(&s2, "sk-[REDACTED]");
    AIZA_TOKEN_RE
        .replace_all(&s3, "AIza[REDACTED]")
        .into_owned()
}

pub fn redact_trace_payload(value: &Value) -> Value {
    match value {
        Value::String(s) => Value::String(redact_string(s)),
        Value::Array(arr) => Value::Array(arr.iter().map(redact_trace_payload).collect()),
        Value::Object(map) => {
            let is_image_block = map.get("type").and_then(Value::as_str) == Some("image")
                && map.get("data").is_some_and(Value::is_string);
            let mut out = Map::with_capacity(map.len());
            for (k, v) in map {
                if SENSITIVE_HEADER_RE.is_match(k) {
                    let masked = match v {
                        Value::Array(items) => Value::Array(
                            items
                                .iter()
                                .map(|_| Value::String("[REDACTED_HEADER]".to_string()))
                                .collect(),
                        ),
                        Value::Null => Value::Null,
                        _ => Value::String("[REDACTED_HEADER]".to_string()),
                    };
                    out.insert(k.clone(), masked);
                    continue;
                }
                if is_image_block
                    && k == "data"
                    && let Some(data_str) = v.as_str()
                {
                    out.insert(
                        k.clone(),
                        Value::String(format!(
                            "[REDACTED_IMAGE_BASE64 len={} sha256={}]",
                            data_str.len(),
                            sha12(data_str.as_bytes())
                        )),
                    );
                    continue;
                }
                out.insert(k.clone(), redact_trace_payload(v));
            }
            Value::Object(out)
        }
        other => other.clone(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChainDivergence {
    pub matched_prefix: usize,
    pub divergence_index: Option<usize>,
    pub incoming_length: usize,
    pub kin_length: usize,
}

pub fn compute_chain_divergence(chain: &[String], kin_chain: Option<&[String]>) -> ChainDivergence {
    let incoming_length = chain.len();
    let Some(kin) = kin_chain else {
        return ChainDivergence {
            matched_prefix: 0,
            divergence_index: None,
            incoming_length,
            kin_length: 0,
        };
    };
    if kin.is_empty() {
        return ChainDivergence {
            matched_prefix: 0,
            divergence_index: None,
            incoming_length,
            kin_length: 0,
        };
    }
    let min_len = incoming_length.min(kin.len());
    let mut matched_prefix = 0;
    while matched_prefix < min_len && chain[matched_prefix] == kin[matched_prefix] {
        matched_prefix += 1;
    }
    let divergence_index = if matched_prefix < min_len {
        Some(matched_prefix)
    } else if incoming_length < kin.len() {
        Some(incoming_length)
    } else {
        None
    };
    ChainDivergence {
        matched_prefix,
        divergence_index,
        incoming_length,
        kin_length: kin.len(),
    }
}

#[derive(Debug, Clone)]
pub struct TraceRecorderConfig {
    pub enabled: bool,
    pub dir: PathBuf,
    pub redact: bool,
    pub max_entries: usize,
}

pub fn resolve_trace_config(acp_cfg: &AcpDriverConfig, base_dir: &Path) -> TraceRecorderConfig {
    let trace_obj = acp_cfg.trace.as_ref();
    let env_dir = env::var("MOLTEN_TRACE_DIR")
        .or_else(|_| env::var("BRIDGE_TRACE_DIR"))
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let cfg_dir = trace_obj
        .and_then(|t| t.dir.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .or_else(|| {
            acp_cfg
                .trace_dir
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
        });
    let explicit_enabled = trace_obj.and_then(|t| t.enabled);
    let enabled = match explicit_enabled {
        Some(false) => false,
        Some(true) => true,
        None => cfg_dir.is_some() || env_dir.is_some(),
    };
    let dir = cfg_dir
        .or(env_dir)
        .map(PathBuf::from)
        .unwrap_or_else(|| base_dir.join("traces"));
    let redact = trace_obj.and_then(|t| t.redact).unwrap_or(false);
    let max_entries = trace_obj
        .and_then(|t| t.max_entries)
        .filter(|&n| n > 0)
        .unwrap_or(200);
    TraceRecorderConfig {
        enabled: enabled && !dir.as_os_str().is_empty(),
        dir,
        redact,
        max_entries,
    }
}

#[derive(Debug, Clone)]
pub struct TraceRecorder {
    cfg: TraceRecorderConfig,
}

impl TraceRecorder {
    pub fn new(cfg: TraceRecorderConfig) -> Self {
        Self { cfg }
    }

    pub fn from_acp_config(acp_cfg: &AcpDriverConfig, base_dir: &Path) -> Self {
        Self::new(resolve_trace_config(acp_cfg, base_dir))
    }

    pub fn enabled(&self) -> bool {
        self.cfg.enabled
    }

    pub fn config(&self) -> &TraceRecorderConfig {
        &self.cfg
    }

    fn rotate(&self) {
        let Ok(entries) = fs::read_dir(&self.cfg.dir) else {
            return;
        };
        let mut names: Vec<String> = entries
            .flatten()
            .filter_map(|e| e.file_name().into_string().ok())
            .filter(|name| TRACE_FILE_RE.is_match(name))
            .collect();
        names.sort();
        while names.len() > self.cfg.max_entries {
            let victim = names.remove(0);
            let _ = fs::remove_file(self.cfg.dir.join(victim));
        }
    }

    pub fn record(
        &self,
        rid: &str,
        inbound: &Value,
        normalized: &Value,
        outbound: &Value,
    ) -> Option<PathBuf> {
        if !self.cfg.enabled {
            return None;
        }
        let raw_rid = if rid.is_empty() { "-" } else { rid };
        let sanitized: String = raw_rid
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                    c
                } else {
                    '_'
                }
            })
            .take(48)
            .collect();
        let safe_rid = if sanitized.is_empty() {
            "req"
        } else {
            &sanitized
        };
        let entry = json!({
            "schemaVersion": 1,
            "rid": raw_rid,
            "ts": Utc::now().to_rfc3339(),
            "redacted": self.cfg.redact,
            "inbound": if self.cfg.redact { redact_trace_payload(inbound) } else { inbound.clone() },
            "normalized": if self.cfg.redact { redact_trace_payload(normalized) } else { normalized.clone() },
            "acpOutbound": if self.cfg.redact { redact_trace_payload(outbound) } else { outbound.clone() },
        });
        let bytes = serde_json::to_vec_pretty(&entry).ok()?;
        let seq = TRACE_SEQ.fetch_add(1, Ordering::Relaxed) + 1;
        let file_name = format!("trace-{:013}-{seq:06}-{safe_rid}.json", now_ms());
        let target = self.cfg.dir.join(file_name);
        write_bytes_atomic_0600(&target, &bytes).ok()?;
        self.rotate();
        Some(target)
    }
}
