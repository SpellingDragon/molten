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

    /// Merge the handle table and policy of `old_session_id` into `new_session_id` so
    /// handles minted before a same-process session rebuild or failover keep resolving.
    /// Existing mappings in `new_session_id` win on collision, and the old session record
    /// stays intact for delayed callbacks that still carry the previous id. Returns the
    /// number of handle entries newly added to `new_session_id`.
    pub fn migrate_session(&self, old_session_id: &str, new_session_id: &str) -> usize {
        if old_session_id.is_empty()
            || new_session_id.is_empty()
            || old_session_id == new_session_id
        {
            return 0;
        }
        let mut inner = self.lock();
        let Some(old_state) = inner.sessions.get(old_session_id) else {
            return 0;
        };
        let inherited_policy = old_state.policy.clone();
        let old_entries: Vec<HandleEntry> = old_state
            .entries
            .iter()
            .map(|entry| HandleEntry {
                handle: entry.handle.clone(),
                secret: entry.secret.clone(),
                rule: entry.rule.clone(),
                masked_digest: entry.masked_digest.clone(),
            })
            .collect();
        let new_state = inner
            .sessions
            .entry(new_session_id.to_string())
            .or_insert_with(|| SessionState {
                policy: inherited_policy,
                ..SessionState::default()
            });
        let mut migrated = 0;
        for entry in old_entries {
            if new_state.by_handle.contains_key(&entry.handle) {
                continue;
            }
            let index = new_state.entries.len();
            new_state.by_handle.insert(entry.handle.clone(), index);
            new_state
                .by_secret
                .entry(entry.secret.clone())
                .or_insert(index);
            new_state.entries.push(entry);
            migrated += 1;
        }
        migrated
    }

    /// Scan every string in `value` for `$MOLTEN_VAULT_*` handle tokens that have no entry
    /// in `session_id`'s in-memory handle table, such as handles left over after a hub cold
    /// restart. Sessions whose policy disables redaction or exempts `tool_name` report
    /// nothing. Returns the deduplicated handles in lexicographic order.
    pub fn find_unresolved_handles(
        &self,
        session_id: &str,
        tool_name: &str,
        value: &Value,
    ) -> Vec<String> {
        let guard = self.lock();
        let state = guard.sessions.get(session_id);
        if state.is_some_and(|state| !allows_redaction(&state.policy, tool_name)) {
            return Vec::new();
        }
        let mut tokens = Vec::new();
        collect_handle_tokens(value, &mut tokens);
        tokens.sort_unstable();
        tokens.dedup();
        tokens
            .into_iter()
            .filter(|token| state.is_none_or(|state| !state.by_handle.contains_key(token)))
            .collect()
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

fn is_handle_token_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-')
}

fn collect_handle_tokens(value: &Value, tokens: &mut Vec<String>) {
    match value {
        Value::String(text) => collect_handle_tokens_in_str(text, tokens),
        Value::Array(items) => {
            for item in items {
                collect_handle_tokens(item, tokens);
            }
        }
        Value::Object(map) => {
            for item in map.values() {
                collect_handle_tokens(item, tokens);
            }
        }
        _ => {}
    }
}

fn collect_handle_tokens_in_str(text: &str, tokens: &mut Vec<String>) {
    let mut rest = text;
    while let Some(pos) = rest.find(HANDLE_PREFIX) {
        let tail = &rest[pos..];
        let after_prefix = &tail[HANDLE_PREFIX.len()..];
        if let Some(len) = handle_token_len(after_prefix) {
            let end = HANDLE_PREFIX.len() + len;
            tokens.push(tail[..end].to_string());
            rest = &tail[end..];
        } else {
            rest = &tail[HANDLE_PREFIX.len()..];
        }
    }
}

fn handle_token_len(after_prefix: &str) -> Option<usize> {
    // Rule-style `$MOLTEN_VAULT_<rule>_<digits>` token: the maximal run of rule characters
    // ending in `_<digits>`.
    let run_len = after_prefix
        .bytes()
        .take_while(|byte| is_handle_token_byte(*byte))
        .count();
    if run_len > 0 {
        if let Some(underscore) = after_prefix[..run_len].rfind('_') {
            let digits = &after_prefix[underscore + 1..run_len];
            if underscore > 0
                && !digits.is_empty()
                && digits.bytes().all(|byte| byte.is_ascii_digit())
            {
                return Some(run_len);
            }
        }
    }
    // Fixed-width minted handle `$MOLTEN_VAULT_<16 uppercase hex digits>`.
    if run_len == HANDLE_HEX_WIDTH
        && after_prefix.as_bytes()[..HANDLE_HEX_WIDTH]
            .iter()
            .all(|byte| byte.is_ascii_digit() || matches!(*byte, b'A'..=b'F'))
    {
        return Some(HANDLE_HEX_WIDTH);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn migrate_session_moves_handles_and_rehydrates_new_session() {
        let vault = SessionVaultStore::new();
        let secret = "sk-live-0123456789abcdefghijklmnop";
        let handle = vault.scrub_inbound_text("old-session", "read_file", secret);
        assert!(handle.starts_with(HANDLE_PREFIX));
        assert_ne!(handle, secret);

        assert_eq!(vault.migrate_session("", "new-session"), 0);
        assert_eq!(vault.migrate_session("old-session", ""), 0);
        assert_eq!(vault.migrate_session("old-session", "old-session"), 0);
        assert_eq!(vault.migrate_session("missing", "new-session"), 0);
        assert!(vault.status_snapshot("new-session").is_empty());

        assert_eq!(vault.migrate_session("old-session", "new-session"), 1);
        assert_eq!(vault.migrate_session("old-session", "new-session"), 0);
        assert_eq!(vault.status_snapshot("new-session").len(), 1);
        assert_eq!(
            vault.scrub_inbound_text("new-session", "read_file", secret),
            handle
        );

        let mut payload = json!({ "nested": [{ "value": handle }] });
        assert_eq!(
            vault.rehydrate_outbound_json("new-session", &mut payload),
            1
        );
        assert_eq!(payload["nested"][0]["value"], json!(secret));

        let mut old_payload = json!({
            "value": vault.scrub_inbound_text("old-session", "read_file", secret)
        });
        assert_eq!(
            vault.rehydrate_outbound_json("old-session", &mut old_payload),
            1
        );
        assert_eq!(old_payload["value"], json!(secret));
    }

    #[test]
    fn migrate_session_inherits_policy_only_for_uninitialized_target() {
        let vault = SessionVaultStore::new();
        let secret = "sk-policy-0123456789abcdefghijklmnop";
        let _ = vault.scrub_inbound_text("old-policy", "read_file", secret);
        let inherited = SessionVaultPolicy {
            enabled: false,
            exempt_tools: vec!["write_file".to_string()],
        };
        vault.set_session_policy("old-policy", inherited.clone());

        assert_eq!(vault.migrate_session("old-policy", "fresh-target"), 1);
        assert_eq!(vault.session_policy("fresh-target"), inherited);

        vault.set_session_policy(
            "existing-target",
            SessionVaultPolicy {
                enabled: true,
                exempt_tools: Vec::new(),
            },
        );
        assert_eq!(vault.migrate_session("old-policy", "existing-target"), 1);
        assert_eq!(
            vault.session_policy("existing-target"),
            SessionVaultPolicy::default()
        );
    }

    #[test]
    fn unrelated_session_cannot_rehydrate_without_migrate_session() {
        let vault = SessionVaultStore::new();
        let secret = concat!("ghp_", "0123456789abcdefghijklmnopqrstuvwxyz");
        let handle = vault.scrub_inbound_text("owner-session", "read_file", secret);
        let mut payload = json!({ "content": format!("token={handle}") });

        assert_eq!(
            vault.rehydrate_outbound_json("stranger-session", &mut payload),
            0
        );
        assert_eq!(payload["content"], json!(format!("token={handle}")));
        assert_eq!(
            vault.find_unresolved_handles("stranger-session", "write_file", &payload),
            vec![handle]
        );
    }

    #[test]
    fn find_unresolved_handles_catches_nested_dangling_tokens_after_cold_restart() {
        let cold = SessionVaultStore::new();
        let value = json!({
            "headers": { "authorization": "Bearer $MOLTEN_VAULT_openai_key_1" },
            "steps": [
                { "prompt": "reuse $MOLTEN_VAULT_openai_key_1 and $MOLTEN_VAULT_github_token_42" },
                "tail $MOLTEN_VAULT_openai_key_1",
                "$MOLTEN_VAULT_not_a_handle",
                42
            ],
            "plain": "no handles here"
        });
        assert_eq!(
            cold.find_unresolved_handles("cold-session", "write_file", &value),
            vec![
                "$MOLTEN_VAULT_github_token_42".to_string(),
                "$MOLTEN_VAULT_openai_key_1".to_string(),
            ]
        );

        let warm = SessionVaultStore::new();
        let minted = warm.scrub_inbound_text(
            "warm-session",
            "read_file",
            "sk-coldrestart-0123456789abcdef",
        );
        let cold_after_restart = SessionVaultStore::new();
        let minted_value = json!({ "args": { "content": format!("key={minted}") } });
        assert_eq!(
            cold_after_restart.find_unresolved_handles("warm-session", "write_file", &minted_value),
            vec![minted]
        );
    }

    #[test]
    fn find_unresolved_handles_skips_resolved_plaintext_and_exempt_policies() {
        let vault = SessionVaultStore::new();
        let secret = "sk-resolved-0123456789abcdef";
        let handle = vault.scrub_inbound_text("warm-session", "read_file", secret);
        let mut value = json!({ "content": format!("token={handle}") });
        assert!(
            vault
                .find_unresolved_handles("warm-session", "write_file", &value)
                .is_empty()
        );
        assert_eq!(vault.rehydrate_outbound_json("warm-session", &mut value), 1);
        assert_eq!(value["content"], json!(format!("token={secret}")));
        assert!(
            vault
                .find_unresolved_handles("warm-session", "write_file", &value)
                .is_empty()
        );

        let dangling = json!({ "content": "$MOLTEN_VAULT_openai_key_1" });
        vault.set_session_policy(
            "disabled-session",
            SessionVaultPolicy {
                enabled: false,
                exempt_tools: Vec::new(),
            },
        );
        assert!(
            vault
                .find_unresolved_handles("disabled-session", "write_file", &dangling)
                .is_empty()
        );

        vault.set_session_policy(
            "exempt-session",
            SessionVaultPolicy {
                enabled: true,
                exempt_tools: vec!["write_file".to_string()],
            },
        );
        assert!(
            vault
                .find_unresolved_handles("exempt-session", "write_file", &dangling)
                .is_empty()
        );
        assert_eq!(
            vault.find_unresolved_handles("exempt-session", "read_file", &dangling),
            vec!["$MOLTEN_VAULT_openai_key_1".to_string()]
        );
    }
}
