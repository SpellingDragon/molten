//! Session-scoped credential vault: inbound scrubbing into fixed-width
//! `$MOLTEN_VAULT_<16 uppercase hex digits>` handles and outbound JSON rehydration.

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;
use std::sync::{LazyLock, Mutex, MutexGuard};

use regex::{Captures, Regex, RegexBuilder};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

const HANDLE_PREFIX: &str = "$MOLTEN_VAULT_";
// Every handle suffix is exactly this many uppercase hex digits (a zero-padded u64), so
// no handle is a textual prefix of another and rehydration parses a fixed-width slice.
const HANDLE_HEX_WIDTH: usize = 16;
const MAX_HANDLES_PER_SESSION: usize = 4096;
const MAX_CUSTOM_PATTERN_LEN: usize = 4096;
const MAX_RULE_NAME_LEN: usize = 64;
const MAX_CUSTOM_REGEX_SIZE: usize = 1024 * 1024;

struct CompiledRule {
    name: String,
    regex: Regex,
}

static BUILTIN_RULES: LazyLock<Vec<CompiledRule>> = LazyLock::new(|| {
    const PATTERNS: &[(&str, &str)] = &[
        (
            "private_key_pem",
            r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----",
        ),
        (
            "url_basic_auth",
            r"(?i)\b[a-z][a-z0-9+.-]*://[^\s/:@]+:[^\s/@]+@",
        ),
        ("sk_token", r"\bsk-[A-Za-z0-9_-]{12,}\b"),
        ("aiza_token", r"\bAIza[0-9A-Za-z_-]{20,}\b"),
        (
            "aws_access_key_id",
            r"\b(?:AKIA|ASIA|ABIA|ACCA)[0-9A-Z]{16}\b",
        ),
        (
            "github_token",
            r"\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})\b",
        ),
        ("slack_token", r"\bxox[baprs]-[A-Za-z0-9-]{10,}\b"),
        (
            "jwt",
            r"\beyJ[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\b",
        ),
        ("bearer_token", r"(?i)\bBearer\s+[A-Za-z0-9._~+/=-]{16,}"),
    ];
    PATTERNS
        .iter()
        .map(|(name, pattern)| CompiledRule {
            name: (*name).to_string(),
            regex: Regex::new(pattern).expect("built-in vault rule compiles"),
        })
        .collect()
});

/// Per-session redaction switch and tool exemption list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct SessionVaultPolicy {
    pub enabled: bool,
    #[serde(alias = "exempt_tools")]
    pub exempt_tools: Vec<String>,
}

impl Default for SessionVaultPolicy {
    fn default() -> Self {
        Self {
            enabled: true,
            exempt_tools: Vec::new(),
        }
    }
}

/// Custom pattern supplied at runtime; `name` is the rule label reported in status snapshots.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VaultPatternSpec {
    pub name: String,
    pub pattern: String,
}

/// Public view of one allocated handle; carries the rule name, the handle and a digest,
/// never the secret bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VaultHandleSummary {
    pub handle: String,
    pub rule: String,
    pub masked_digest: String,
}

struct HandleEntry {
    handle: String,
    secret: String,
    rule: String,
    masked_digest: String,
}

#[derive(Default)]
struct SessionState {
    policy: SessionVaultPolicy,
    entries: Vec<HandleEntry>,
    by_secret: HashMap<String, usize>,
    by_handle: HashMap<String, usize>,
}

impl SessionState {
    fn intern(&mut self, next_handle_id: &mut u64, rule: &str, secret: &str) -> String {
        if let Some(&index) = self.by_secret.get(secret) {
            return self.entries[index].handle.clone();
        }
        if self.entries.len() >= MAX_HANDLES_PER_SESSION {
            return format!(
                "[MOLTEN_VAULT_OVERFLOW rule={rule} digest={}]",
                masked_digest(secret)
            );
        }
        *next_handle_id += 1;
        let handle = format!(
            "{HANDLE_PREFIX}{:0width$X}",
            *next_handle_id,
            width = HANDLE_HEX_WIDTH
        );
        let index = self.entries.len();
        self.entries.push(HandleEntry {
            handle: handle.clone(),
            secret: secret.to_string(),
            rule: rule.to_string(),
            masked_digest: masked_digest(secret),
        });
        self.by_secret.insert(secret.to_string(), index);
        self.by_handle.insert(handle.clone(), index);
        handle
    }
}

#[derive(Default)]
struct VaultInner {
    next_handle_id: u64,
    sessions: HashMap<String, SessionState>,
    custom_rules: Vec<CompiledRule>,
}

/// Per-session credential vault shared across the execution planes of one session.
///
/// Handles are unique across the whole store, so a handle minted for one session is
/// never resolvable by another session.
pub struct SessionVaultStore {
    inner: Mutex<VaultInner>,
}

impl Default for SessionVaultStore {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for SessionVaultStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inner = self.lock();
        formatter
            .debug_struct("SessionVaultStore")
            .field("sessions", &inner.sessions.len())
            .field("custom_rules", &inner.custom_rules.len())
            .finish()
    }
}

impl SessionVaultStore {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(VaultInner::default()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, VaultInner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Replace every built-in or custom rule match with a session handle. The same secret
    /// in the same session yields the same handle; a session whose policy disables redaction
    /// or exempts `tool_name` receives the text unchanged.
    pub fn scrub_inbound_text(&self, session_id: &str, tool_name: &str, text: &str) -> String {
        if text.is_empty() {
            return String::new();
        }
        let mut guard = self.lock();
        let VaultInner {
            next_handle_id,
            sessions,
            custom_rules,
        } = &mut *guard;
        let allowed = sessions
            .get(session_id)
            .is_none_or(|state| allows_redaction(&state.policy, tool_name));
        if !allowed {
            return text.to_string();
        }
        let state = sessions.entry(session_id.to_string()).or_default();
        let mut current = text.to_string();
        for rule in BUILTIN_RULES.iter().chain(custom_rules.iter()) {
            let next = match rule.regex.replace_all(&current, |caps: &Captures<'_>| {
                state.intern(next_handle_id, &rule.name, &caps[0])
            }) {
                Cow::Owned(next) => next,
                Cow::Borrowed(_) => continue,
            };
            current = next;
        }
        current
    }

    /// Recursively restore handles belonging to `session_id` inside JSON strings, returning
    /// the number of handle occurrences restored. Handles of other sessions stay verbatim.
    pub fn rehydrate_outbound_json(&self, session_id: &str, value: &mut Value) -> usize {
        let guard = self.lock();
        let Some(state) = guard.sessions.get(session_id) else {
            return 0;
        };
        rehydrate_value(state, value)
    }

    /// Compile and register a runtime custom rule. Patterns that fail to compile, match the
    /// empty string, or exceed the length / compiled-size limits are rejected without
    /// touching the existing rule set.
    pub fn add_custom_pattern(&self, spec: VaultPatternSpec) -> Result<(), String> {
        let name = spec.name.trim().to_string();
        if name.is_empty()
            || name.chars().count() > MAX_RULE_NAME_LEN
            || !name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
        {
            return Err(format!(
                "invalid_rule_name: use 1-{MAX_RULE_NAME_LEN} ASCII letters, digits, '_', '-' or '.'"
            ));
        }
        if spec.pattern.is_empty() || spec.pattern.len() > MAX_CUSTOM_PATTERN_LEN {
            return Err(format!(
                "invalid_pattern: pattern length must be 1-{MAX_CUSTOM_PATTERN_LEN} bytes"
            ));
        }
        let regex = RegexBuilder::new(&spec.pattern)
            .size_limit(MAX_CUSTOM_REGEX_SIZE)
            .build()
            .map_err(|error| format!("invalid_pattern: {error}"))?;
        if regex.is_match("") {
            return Err("invalid_pattern: pattern matches the empty string".to_string());
        }
        let mut inner = self.lock();
        if BUILTIN_RULES.iter().any(|rule| rule.name == name)
            || inner.custom_rules.iter().any(|rule| rule.name == name)
        {
            return Err(format!("duplicate_rule_name: {name}"));
        }
        inner.custom_rules.push(CompiledRule { name, regex });
        Ok(())
    }

    /// Replace the whole policy of one session; handles already allocated for it stay valid.
    pub fn set_session_policy(&self, session_id: &str, policy: SessionVaultPolicy) {
        let mut inner = self.lock();
        let state = inner.sessions.entry(session_id.to_string()).or_default();
        state.policy = policy;
    }

    pub fn session_policy(&self, session_id: &str) -> SessionVaultPolicy {
        self.lock()
            .sessions
            .get(session_id)
            .map(|state| state.policy.clone())
            .unwrap_or_default()
    }

    /// Snapshot of the handles allocated for `session_id`, in allocation order.
    pub fn status_snapshot(&self, session_id: &str) -> Vec<VaultHandleSummary> {
        let inner = self.lock();
        inner
            .sessions
            .get(session_id)
            .map(|state| {
                state
                    .entries
                    .iter()
                    .map(|entry| VaultHandleSummary {
                        handle: entry.handle.clone(),
                        rule: entry.rule.clone(),
                        masked_digest: entry.masked_digest.clone(),
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Built-in rule names followed by registered custom rule names.
    pub fn rule_names(&self) -> Vec<String> {
        let inner = self.lock();
        BUILTIN_RULES
            .iter()
            .chain(inner.custom_rules.iter())
            .map(|rule| rule.name.clone())
            .collect()
    }

    /// Drop the handle table and policy of one session; its handles stop resolving.
    pub fn clear_session(&self, session_id: &str) {
        self.lock().sessions.remove(session_id);
    }

    /// Drop every session handle table and policy; custom rules stay registered.
    pub fn clear_all(&self) {
        self.lock().sessions.clear();
    }
}

fn allows_redaction(policy: &SessionVaultPolicy, tool_name: &str) -> bool {
    policy.enabled && !policy.exempt_tools.iter().any(|tool| tool == tool_name)
}

fn masked_digest(secret: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(secret.as_bytes());
    let digest = hex::encode(hasher.finalize());
    format!("sha256:{}", &digest[..12])
}

fn rehydrate_value(state: &SessionState, value: &mut Value) -> usize {
    match value {
        Value::String(text) => {
            let (restored, count) = rehydrate_str(state, text);
            if count > 0 {
                *text = restored;
            }
            count
        }
        Value::Array(items) => items
            .iter_mut()
            .map(|item| rehydrate_value(state, item))
            .sum(),
        Value::Object(map) => map
            .values_mut()
            .map(|item| rehydrate_value(state, item))
            .sum(),
        _ => 0,
    }
}

fn rehydrate_str(state: &SessionState, text: &str) -> (String, usize) {
    if !text.contains(HANDLE_PREFIX) {
        return (String::new(), 0);
    }
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    let mut restored = 0;
    while let Some(pos) = rest.find(HANDLE_PREFIX) {
        let after_prefix = pos + HANDLE_PREFIX.len();
        let handle_end = after_prefix + HANDLE_HEX_WIDTH;
        let matched = if rest.len() >= handle_end
            && rest.as_bytes()[after_prefix..handle_end]
                .iter()
                .all(u8::is_ascii_hexdigit)
        {
            state
                .by_handle
                .get(&rest[pos..handle_end])
                .map(|index| (*index, handle_end))
        } else {
            None
        };
        if let Some((index, end)) = matched {
            out.push_str(&rest[..pos]);
            out.push_str(&state.entries[index].secret);
            restored += 1;
            rest = &rest[end..];
            continue;
        }
        out.push_str(&rest[..after_prefix]);
        rest = &rest[after_prefix..];
    }
    out.push_str(rest);
    (out, restored)
}
