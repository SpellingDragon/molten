//! Session-scoped credential vault: inbound scrubbing into fixed-width
//! `$MOLTEN_VAULT_<16 uppercase hex digits>` handles and outbound JSON rehydration.
//!
//! Callers may construct an ephemeral in-memory vault via [`SessionVaultStore::new`] or a
//! restart-safe AEAD-backed vault via [`SessionVaultStore::with_state_dir`], which stores a
//! 256-bit master key in `vault.key` (mode `0600`) and persists only ChaCha20-Poly1305
//! ciphertexts, random 96-bit nonces, and keyed digests in `state.db`.

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::Path;
use std::sync::{Arc, LazyLock, Mutex, MutexGuard};

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{ChaCha20Poly1305, Key, Nonce};
use rand::RngCore;
use rand::rngs::OsRng;
use regex::{Captures, Regex, RegexBuilder, RegexSet, RegexSetBuilder};
use rusqlite::params;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tracing::warn;

use crate::store::{StateDb, ensure_dir_0700, now_ms, set_mode_0600};

pub const VAULT_KEY_FILENAME: &str = "vault.key";

const HANDLE_PREFIX: &str = "$MOLTEN_VAULT_";
// Every handle suffix is exactly this many uppercase hex digits (a zero-padded u64), so
// no handle is a textual prefix of another and rehydration parses a fixed-width slice.
const HANDLE_HEX_WIDTH: usize = 16;
const MAX_CUSTOM_PATTERN_LEN: usize = 4096;
const MAX_RULE_NAME_LEN: usize = 64;
const MAX_CUSTOM_REGEX_SIZE: usize = 1024 * 1024;
const MAX_CUSTOM_REGEX_SET_SIZE: usize = 16 * 1024 * 1024;
const VAULT_KEY_LEN: usize = 32;
const VAULT_NONCE_LEN: usize = 12;
const VAULT_AAD_DOMAIN: &str = "molten-vault-v1";

const BUILTIN_PATTERNS: &[(&str, &str)] = &[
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

struct CompiledRule {
    name: String,
    pattern: String,
    regex: Regex,
}

static BUILTIN_RULES: LazyLock<Vec<CompiledRule>> = LazyLock::new(|| {
    BUILTIN_PATTERNS
        .iter()
        .map(|(name, pattern)| CompiledRule {
            name: (*name).to_string(),
            pattern: (*pattern).to_string(),
            regex: Regex::new(pattern).expect("built-in vault rule compiles"),
        })
        .collect()
});

static BUILTIN_REGEX_SET: LazyLock<RegexSet> = LazyLock::new(|| {
    RegexSet::new(BUILTIN_PATTERNS.iter().map(|(_, pattern)| *pattern))
        .expect("built-in vault regex set compiles")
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

struct PendingHandle {
    handle: String,
    secret: String,
    rule: String,
    masked_digest: String,
}

struct EncryptedHandleRecord<'a> {
    handle: &'a str,
    rule: &'a str,
    masked_digest: &'a str,
    secret_digest: String,
    nonce: [u8; VAULT_NONCE_LEN],
    ciphertext: Vec<u8>,
}

struct VaultPersistence {
    db: Arc<StateDb>,
    master_key: [u8; VAULT_KEY_LEN],
    cipher: ChaCha20Poly1305,
}

impl VaultPersistence {
    fn open(dir: &Path) -> io::Result<Self> {
        ensure_dir_0700(dir)?;
        let master_key = load_or_create_master_key(dir)?;
        let cipher = ChaCha20Poly1305::new(Key::from_slice(&master_key));
        let db = StateDb::open(dir)?;
        Ok(Self {
            db,
            master_key,
            cipher,
        })
    }

    fn encrypt_record<'a>(
        &self,
        session_id: &str,
        entry: &'a PendingHandle,
    ) -> io::Result<EncryptedHandleRecord<'a>> {
        let (nonce, ciphertext) = encrypt_secret(
            &self.cipher,
            session_id,
            &entry.handle,
            &entry.rule,
            &entry.secret,
        )?;
        Ok(EncryptedHandleRecord {
            handle: &entry.handle,
            rule: &entry.rule,
            masked_digest: &entry.masked_digest,
            secret_digest: secret_digest(&self.master_key, session_id, &entry.secret),
            nonce,
            ciphertext,
        })
    }

    fn load_into_inner(&self, inner: &mut VaultInner) -> io::Result<()> {
        let rule_rows = self.db.with_conn(|conn| {
            let mut stmt =
                conn.prepare("SELECT name, pattern FROM vault_custom_rules ORDER BY ord ASC")?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            rows.collect::<rusqlite::Result<Vec<(String, String)>>>()
        })?;
        for (name, pattern) in rule_rows {
            let rule = compile_custom_rule(&name, &pattern)
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
            if BUILTIN_RULES
                .iter()
                .any(|existing| existing.name == rule.name)
                || inner
                    .custom_rules
                    .iter()
                    .any(|existing| existing.name == rule.name)
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("duplicate_rule_name: {}", rule.name),
                ));
            }
            inner.custom_rules.push(rule);
        }
        inner.custom_regex_set = build_custom_regex_set(&inner.custom_rules);

        let policy_rows = self.db.with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT session_id, policy_json FROM vault_policies ORDER BY session_id ASC",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            rows.collect::<rusqlite::Result<Vec<(String, String)>>>()
        })?;
        for (session_id, policy_json) in policy_rows {
            let policy: SessionVaultPolicy = serde_json::from_str(&policy_json)
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
            inner.sessions.entry(session_id).or_default().policy = policy;
        }

        let handle_rows = self.db.with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT session_id, handle, rule, masked_digest, nonce, ciphertext
                 FROM vault_handles
                 ORDER BY created_at ASC, rowid ASC",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, Vec<u8>>(4)?,
                    row.get::<_, Vec<u8>>(5)?,
                ))
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })?;

        let mut max_handle_id = inner.next_handle_id;
        for (session_id, handle, rule, masked_digest, nonce, ciphertext) in handle_rows {
            let secret = decrypt_secret(
                &self.cipher,
                &session_id,
                &handle,
                &rule,
                &nonce,
                &ciphertext,
            )?;
            if let Some(id) = parse_handle_id(&handle) {
                max_handle_id = max_handle_id.max(id);
            }
            let state = inner.sessions.entry(session_id).or_default();
            let index = state.entries.len();
            state.by_handle.insert(handle.clone(), index);
            state.by_secret.entry(secret.clone()).or_insert(index);
            state.entries.push(HandleEntry {
                handle,
                secret,
                rule,
                masked_digest,
            });
        }
        inner.next_handle_id = max_handle_id;
        Ok(())
    }

    fn persist_handles(&self, session_id: &str, entries: &[PendingHandle]) -> io::Result<()> {
        let mut records = Vec::with_capacity(entries.len());
        for entry in entries {
            records.push(self.encrypt_record(session_id, entry)?);
        }
        let created_at = now_ms();
        self.db.with_tx(|tx| {
            let mut stmt = tx.prepare(
                "INSERT INTO vault_handles
                    (session_id, handle, rule, masked_digest, secret_digest, nonce, ciphertext, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                 ON CONFLICT(session_id, handle) DO UPDATE SET
                    rule = excluded.rule,
                    masked_digest = excluded.masked_digest,
                    secret_digest = excluded.secret_digest,
                    nonce = excluded.nonce,
                    ciphertext = excluded.ciphertext,
                    created_at = excluded.created_at",
            )?;
            for record in &records {
                stmt.execute(params![
                    session_id,
                    record.handle,
                    record.rule,
                    record.masked_digest,
                    record.secret_digest,
                    record.nonce.as_slice(),
                    record.ciphertext.as_slice(),
                    created_at,
                ])?;
            }
            Ok(())
        })
    }

    fn persist_migrated_session(
        &self,
        new_session_id: &str,
        inherited_policy: Option<&SessionVaultPolicy>,
        entries: &[PendingHandle],
    ) -> io::Result<()> {
        let policy_json = match inherited_policy {
            Some(policy) => Some(
                serde_json::to_string(policy)
                    .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?,
            ),
            None => None,
        };
        let mut records = Vec::with_capacity(entries.len());
        for entry in entries {
            records.push(self.encrypt_record(new_session_id, entry)?);
        }
        let now = now_ms();
        self.db.with_tx(|tx| {
            if let Some(json) = policy_json.as_deref() {
                tx.execute(
                    "INSERT OR IGNORE INTO vault_policies (session_id, policy_json, updated_at)
                     VALUES (?1, ?2, ?3)",
                    params![new_session_id, json, now],
                )?;
            }
            if !records.is_empty() {
                let mut stmt = tx.prepare(
                    "INSERT OR IGNORE INTO vault_handles
                        (session_id, handle, rule, masked_digest, secret_digest, nonce, ciphertext, created_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                )?;
                for record in &records {
                    stmt.execute(params![
                        new_session_id,
                        record.handle,
                        record.rule,
                        record.masked_digest,
                        record.secret_digest,
                        record.nonce.as_slice(),
                        record.ciphertext.as_slice(),
                        now,
                    ])?;
                }
            }
            Ok(())
        })
    }

    fn persist_policy(&self, session_id: &str, policy: &SessionVaultPolicy) -> io::Result<()> {
        let policy_json = serde_json::to_string(policy)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
        let updated_at = now_ms();
        self.db.with_tx(|tx| {
            tx.execute(
                "INSERT INTO vault_policies (session_id, policy_json, updated_at)
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT(session_id) DO UPDATE SET
                    policy_json = excluded.policy_json,
                    updated_at = excluded.updated_at",
                params![session_id, policy_json, updated_at],
            )?;
            Ok(())
        })
    }

    fn persist_custom_rule(&self, name: &str, pattern: &str) -> io::Result<()> {
        self.db.with_tx(|tx| {
            tx.execute(
                "INSERT INTO vault_custom_rules (name, pattern) VALUES (?1, ?2)",
                params![name, pattern],
            )?;
            Ok(())
        })
    }

    fn clear_session(&self, session_id: &str) -> io::Result<()> {
        self.db.with_tx(|tx| {
            tx.execute(
                "DELETE FROM vault_handles WHERE session_id = ?1",
                params![session_id],
            )?;
            tx.execute(
                "DELETE FROM vault_policies WHERE session_id = ?1",
                params![session_id],
            )?;
            Ok(())
        })
    }

    fn clear_all(&self) -> io::Result<()> {
        self.db.with_tx(|tx| {
            tx.execute("DELETE FROM vault_handles", [])?;
            tx.execute("DELETE FROM vault_policies", [])?;
            Ok(())
        })
    }
}

#[derive(Default)]
struct SessionState {
    policy: SessionVaultPolicy,
    entries: Vec<HandleEntry>,
    by_secret: HashMap<String, usize>,
    by_handle: HashMap<String, usize>,
}

#[derive(Default)]
struct VaultInner {
    next_handle_id: u64,
    sessions: HashMap<String, SessionState>,
    custom_rules: Vec<CompiledRule>,
    custom_regex_set: Option<RegexSet>,
}

/// Per-session credential vault shared across the execution planes of one session.
///
/// Handles are unique across the whole store, so a handle minted for one session is
/// never resolvable by another session.
pub struct SessionVaultStore {
    inner: Mutex<VaultInner>,
    persistence: Option<VaultPersistence>,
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
            .field("persistent", &self.persistence.is_some())
            .finish()
    }
}

impl SessionVaultStore {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(VaultInner::default()),
            persistence: None,
        }
    }

    /// Open a persistent vault backed by `state.db` and `vault.key` inside `dir`.
    ///
    /// A missing `vault.key` is generated with 32 random bytes and written atomically with
    /// mode `0600`. Existing custom rules, session policies, and AEAD-encrypted handles are
    /// loaded and verified before returning; any corrupted key, tampered ciphertext, or
    /// cross-session forgery fails with `InvalidData`.
    pub fn with_state_dir(dir: &Path) -> io::Result<Self> {
        let persistence = VaultPersistence::open(dir)?;
        let mut inner = VaultInner::default();
        persistence.load_into_inner(&mut inner)?;
        Ok(Self {
            inner: Mutex::new(inner),
            persistence: Some(persistence),
        })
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
            custom_regex_set,
        } = &mut *guard;
        let allowed = sessions
            .get(session_id)
            .is_none_or(|state| allows_redaction(&state.policy, tool_name));
        if !allowed {
            return text.to_string();
        }

        let builtin_matches: Vec<usize> = BUILTIN_REGEX_SET.matches(text).into_iter().collect();
        let custom_matches: Option<Vec<usize>> = if custom_rules.is_empty() {
            Some(Vec::new())
        } else {
            custom_regex_set
                .as_ref()
                .map(|set| set.matches(text).into_iter().collect())
        };
        if builtin_matches.is_empty() && custom_matches.as_ref().is_some_and(Vec::is_empty) {
            return text.to_string();
        }

        let existing_state = sessions.get(session_id);
        let mut current = text.to_string();
        let mut changed_by_builtin = false;
        let mut pending_next_id = *next_handle_id;
        let mut pending_by_secret: HashMap<String, String> = HashMap::new();
        let mut pending_entries: Vec<PendingHandle> = Vec::new();

        for idx in builtin_matches {
            let rule = &BUILTIN_RULES[idx];
            let next = match rule.regex.replace_all(&current, |caps: &Captures<'_>| {
                allocate_handle(
                    existing_state,
                    &mut pending_next_id,
                    &mut pending_by_secret,
                    &mut pending_entries,
                    &rule.name,
                    &caps[0],
                )
            }) {
                Cow::Owned(next) => next,
                Cow::Borrowed(_) => continue,
            };
            current = next;
            changed_by_builtin = true;
        }

        if !custom_rules.is_empty() {
            let indices: Vec<usize> = if !changed_by_builtin && let Some(matched) = custom_matches {
                matched
            } else if let Some(set) = custom_regex_set.as_ref() {
                set.matches(&current).into_iter().collect()
            } else {
                (0..custom_rules.len()).collect()
            };
            for idx in indices {
                let rule = &custom_rules[idx];
                let next = match rule.regex.replace_all(&current, |caps: &Captures<'_>| {
                    allocate_handle(
                        existing_state,
                        &mut pending_next_id,
                        &mut pending_by_secret,
                        &mut pending_entries,
                        &rule.name,
                        &caps[0],
                    )
                }) {
                    Cow::Owned(next) => next,
                    Cow::Borrowed(_) => continue,
                };
                current = next;
            }
        }

        if !pending_entries.is_empty() {
            if let Some(persistence) = &self.persistence
                && let Err(err) = persistence.persist_handles(session_id, &pending_entries)
            {
                warn!(
                    session_id,
                    count = pending_entries.len(),
                    error = %err,
                    "failed to persist vault handles"
                );
                // Keep in-memory state consistent with the failed DB write, while still
                // returning the redacted text so secrets are never leaked fail-open.
                return current;
            }
            let state = sessions.entry(session_id.to_string()).or_default();
            for entry in pending_entries {
                let index = state.entries.len();
                state.by_secret.insert(entry.secret.clone(), index);
                state.by_handle.insert(entry.handle.clone(), index);
                state.entries.push(HandleEntry {
                    handle: entry.handle,
                    secret: entry.secret,
                    rule: entry.rule,
                    masked_digest: entry.masked_digest,
                });
            }
            *next_handle_id = pending_next_id;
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
        let rule = compile_custom_rule(&spec.name, &spec.pattern)?;
        let mut inner = self.lock();
        if BUILTIN_RULES
            .iter()
            .any(|existing| existing.name == rule.name)
            || inner
                .custom_rules
                .iter()
                .any(|existing| existing.name == rule.name)
        {
            return Err(format!("duplicate_rule_name: {}", rule.name));
        }
        if let Some(persistence) = &self.persistence {
            persistence
                .persist_custom_rule(&rule.name, &rule.pattern)
                .map_err(|err| format!("persist_custom_rule: {err}"))?;
        }
        inner.custom_rules.push(rule);
        inner.custom_regex_set = build_custom_regex_set(&inner.custom_rules);
        Ok(())
    }

    /// Replace the whole policy of one session; handles already allocated for it stay valid.
    pub fn set_session_policy(&self, session_id: &str, policy: SessionVaultPolicy) {
        let mut inner = self.lock();
        if let Some(persistence) = &self.persistence
            && let Err(err) = persistence.persist_policy(session_id, &policy)
        {
            warn!(session_id, error = %err, "failed to persist vault policy");
            return;
        }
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
        let mut inner = self.lock();
        if let Some(persistence) = &self.persistence
            && let Err(err) = persistence.clear_session(session_id)
        {
            warn!(session_id, error = %err, "failed to clear persisted vault session");
            return;
        }
        inner.sessions.remove(session_id);
    }

    /// Drop every session handle table and policy; custom rules stay registered.
    pub fn clear_all(&self) {
        let mut inner = self.lock();
        if let Some(persistence) = &self.persistence
            && let Err(err) = persistence.clear_all()
        {
            warn!(error = %err, "failed to clear persisted vault sessions");
            return;
        }
        inner.sessions.clear();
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
        let target_state = inner.sessions.get(new_session_id);
        let target_existed = target_state.is_some();
        let inherited_policy = old_state.policy.clone();
        let to_persist: Vec<PendingHandle> = old_state
            .entries
            .iter()
            .filter(|entry| {
                target_state.is_none_or(|state| !state.by_handle.contains_key(&entry.handle))
            })
            .map(|entry| PendingHandle {
                handle: entry.handle.clone(),
                secret: entry.secret.clone(),
                rule: entry.rule.clone(),
                masked_digest: entry.masked_digest.clone(),
            })
            .collect();
        let migrated = to_persist.len();
        if (!target_existed || !to_persist.is_empty())
            && let Some(persistence) = &self.persistence
        {
            let policy_to_persist = (!target_existed).then_some(&inherited_policy);
            if let Err(err) =
                persistence.persist_migrated_session(new_session_id, policy_to_persist, &to_persist)
            {
                warn!(
                    old_session_id,
                    new_session_id,
                    migrated,
                    error = %err,
                    "failed to persist migrated vault session"
                );
                return 0;
            }
        }
        let new_state = inner
            .sessions
            .entry(new_session_id.to_string())
            .or_insert_with(|| SessionState {
                policy: inherited_policy,
                ..SessionState::default()
            });
        for entry in to_persist {
            let index = new_state.entries.len();
            new_state.by_handle.insert(entry.handle.clone(), index);
            new_state
                .by_secret
                .entry(entry.secret.clone())
                .or_insert(index);
            new_state.entries.push(HandleEntry {
                handle: entry.handle,
                secret: entry.secret,
                rule: entry.rule,
                masked_digest: entry.masked_digest,
            });
        }
        migrated
    }

    /// Scan every string in `value` for `$MOLTEN_VAULT_*` handle tokens that have no entry
    /// in `session_id`'s handle table. Sessions whose policy disables redaction or exempts
    /// `tool_name` report nothing. Returns the deduplicated handles in lexicographic order.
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

fn read_existing_master_key(key_path: &Path) -> io::Result<[u8; VAULT_KEY_LEN]> {
    let bytes = fs::read(key_path)?;
    if bytes.len() != VAULT_KEY_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "invalid vault key length in {VAULT_KEY_FILENAME}: expected {VAULT_KEY_LEN} bytes, got {}",
                bytes.len()
            ),
        ));
    }
    set_mode_0600(key_path);
    let mut key = [0u8; VAULT_KEY_LEN];
    key.copy_from_slice(&bytes);
    Ok(key)
}

fn load_or_create_master_key(dir: &Path) -> io::Result<[u8; VAULT_KEY_LEN]> {
    let key_path = dir.join(VAULT_KEY_FILENAME);
    match read_existing_master_key(&key_path) {
        Ok(key) => Ok(key),
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            let mut key = [0u8; VAULT_KEY_LEN];
            OsRng.fill_bytes(&mut key);
            // Write the full 32-byte key into a private temp file and publish via hard_link
            // so concurrent cold starts never overwrite an existing key or expose a partial file.
            let tmp_path = dir.join(format!(
                "{VAULT_KEY_FILENAME}.{}.{:016x}.tmp",
                std::process::id(),
                OsRng.next_u64()
            ));
            let write_res = (|| -> io::Result<()> {
                let mut opts = OpenOptions::new();
                opts.write(true).create_new(true);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    opts.mode(0o600);
                }
                let mut file = opts.open(&tmp_path)?;
                set_mode_0600(&tmp_path);
                file.write_all(&key)?;
                file.sync_all()?;
                Ok(())
            })();
            if let Err(err) = write_res {
                let _ = fs::remove_file(&tmp_path);
                return Err(err);
            }
            let link_res = fs::hard_link(&tmp_path, &key_path);
            let _ = fs::remove_file(&tmp_path);
            match link_res {
                Ok(()) => {
                    set_mode_0600(&key_path);
                    Ok(key)
                }
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                    read_existing_master_key(&key_path)
                }
                Err(err) => Err(err),
            }
        }
        Err(err) => Err(err),
    }
}

fn build_aad(session_id: &str, handle: &str, rule: &str) -> Vec<u8> {
    format!("{VAULT_AAD_DOMAIN}\0{session_id}\0{handle}\0{rule}").into_bytes()
}

fn encrypt_secret(
    cipher: &ChaCha20Poly1305,
    session_id: &str,
    handle: &str,
    rule: &str,
    secret: &str,
) -> io::Result<([u8; VAULT_NONCE_LEN], Vec<u8>)> {
    let mut nonce = [0u8; VAULT_NONCE_LEN];
    OsRng.fill_bytes(&mut nonce);
    let aad = build_aad(session_id, handle, rule);
    let ciphertext = cipher
        .encrypt(
            Nonce::from_slice(&nonce),
            Payload {
                msg: secret.as_bytes(),
                aad: &aad,
            },
        )
        .map_err(|_| io::Error::other("vault AEAD encryption failed"))?;
    Ok((nonce, ciphertext))
}

fn decrypt_secret(
    cipher: &ChaCha20Poly1305,
    session_id: &str,
    handle: &str,
    rule: &str,
    nonce: &[u8],
    ciphertext: &[u8],
) -> io::Result<String> {
    if nonce.len() != VAULT_NONCE_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "invalid vault nonce length for session={session_id} handle={handle}: expected {VAULT_NONCE_LEN}, got {}",
                nonce.len()
            ),
        ));
    }
    let aad = build_aad(session_id, handle, rule);
    let plaintext = cipher
        .decrypt(
            Nonce::from_slice(nonce),
            Payload {
                msg: ciphertext,
                aad: &aad,
            },
        )
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "vault AEAD authentication failed for session={session_id} handle={handle}"
                ),
            )
        })?;
    String::from_utf8(plaintext).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("vault plaintext is not valid UTF-8 for session={session_id} handle={handle}"),
        )
    })
}

fn compile_custom_rule(raw_name: &str, pattern: &str) -> Result<CompiledRule, String> {
    let name = raw_name.trim().to_string();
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
    if pattern.is_empty() || pattern.len() > MAX_CUSTOM_PATTERN_LEN {
        return Err(format!(
            "invalid_pattern: pattern length must be 1-{MAX_CUSTOM_PATTERN_LEN} bytes"
        ));
    }
    let regex = RegexBuilder::new(pattern)
        .size_limit(MAX_CUSTOM_REGEX_SIZE)
        .build()
        .map_err(|error| format!("invalid_pattern: {error}"))?;
    if regex.is_match("") {
        return Err("invalid_pattern: pattern matches the empty string".to_string());
    }
    Ok(CompiledRule {
        name,
        pattern: pattern.to_string(),
        regex,
    })
}

fn build_custom_regex_set(rules: &[CompiledRule]) -> Option<RegexSet> {
    if rules.is_empty() {
        return None;
    }
    let limit = MAX_CUSTOM_REGEX_SIZE
        .saturating_mul(rules.len())
        .min(MAX_CUSTOM_REGEX_SET_SIZE);
    RegexSetBuilder::new(rules.iter().map(|rule| rule.pattern.as_str()))
        .size_limit(limit)
        .build()
        .ok()
}

fn allocate_handle(
    existing_state: Option<&SessionState>,
    pending_next_id: &mut u64,
    pending_by_secret: &mut HashMap<String, String>,
    pending_entries: &mut Vec<PendingHandle>,
    rule: &str,
    secret: &str,
) -> String {
    if let Some(state) = existing_state
        && let Some(&index) = state.by_secret.get(secret)
    {
        return state.entries[index].handle.clone();
    }
    if let Some(handle) = pending_by_secret.get(secret) {
        return handle.clone();
    }
    *pending_next_id += 1;
    let handle = format!(
        "{HANDLE_PREFIX}{:0width$X}",
        *pending_next_id,
        width = HANDLE_HEX_WIDTH
    );
    pending_by_secret.insert(secret.to_string(), handle.clone());
    pending_entries.push(PendingHandle {
        handle: handle.clone(),
        secret: secret.to_string(),
        rule: rule.to_string(),
        masked_digest: masked_digest(secret),
    });
    handle
}

fn parse_handle_id(handle: &str) -> Option<u64> {
    let suffix = handle.strip_prefix(HANDLE_PREFIX)?;
    if suffix.len() != HANDLE_HEX_WIDTH || !suffix.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    u64::from_str_radix(suffix, 16).ok()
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

fn secret_digest(master_key: &[u8; VAULT_KEY_LEN], session_id: &str, secret: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(master_key);
    hasher.update(b"\0");
    hasher.update(session_id.as_bytes());
    hasher.update(b"\0");
    hasher.update(secret.as_bytes());
    hex::encode(hasher.finalize())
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
    use crate::store::STATE_DB_FILENAME;
    use serde_json::json;
    use std::collections::HashSet;
    use tempfile::tempdir;

    fn assert_db_files_lack_secret(dir: &Path, secret: &str) {
        let needle = secret.as_bytes();
        for suffix in ["", "-wal", "-shm"] {
            let path = dir.join(format!("{STATE_DB_FILENAME}{suffix}"));
            if !path.is_file() {
                continue;
            }
            let raw = fs::read(&path).expect("read state db file");
            assert!(
                !raw.windows(needle.len()).any(|window| window == needle),
                "plaintext secret leaked into {}",
                path.display()
            );
        }
    }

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

    #[test]
    fn persistent_vault_round_trips_across_restart_without_plaintext_in_db() {
        let tmp = tempdir().expect("tempdir");
        let dir = tmp.path();

        let sk_secret = "sk-persist-0123456789abcdefghij";
        let gh_secret = concat!("ghp_", "9876543210zyxwvutsrqponmlkjihg");
        let aws_secret = concat!("AKIA", "IOSFODNN7EXAMPLE");
        let custom_secret = "CORP-ALPHA9876543210";
        let other_secret = "sk-other-0123456789abcdefghijkl";
        let next_secret = "sk-after-0123456789abcdefghijkl";

        let policy = SessionVaultPolicy {
            enabled: true,
            exempt_tools: vec!["debug_dump".to_string()],
        };

        let (sk_handle, gh_handle, aws_handle, custom_handle, old_max_id) = {
            let store = SessionVaultStore::with_state_dir(dir).expect("open store1");
            let key_path = dir.join(VAULT_KEY_FILENAME);
            let key_bytes = fs::read(&key_path).expect("read vault.key");
            assert_eq!(key_bytes.len(), VAULT_KEY_LEN);
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = fs::metadata(&key_path)
                    .expect("metadata")
                    .permissions()
                    .mode()
                    & 0o777;
                assert_eq!(mode, 0o600, "vault.key must be 0600, got {mode:o}");
            }

            store
                .add_custom_pattern(VaultPatternSpec {
                    name: "corp_token".to_string(),
                    pattern: r"\bCORP-[A-Z0-9]{12,}\b".to_string(),
                })
                .expect("add custom pattern");
            assert!(
                store
                    .add_custom_pattern(VaultPatternSpec {
                        name: "corp_token".to_string(),
                        pattern: r"\bCORP-[A-Z0-9]{12,}\b".to_string(),
                    })
                    .is_err()
            );

            store.set_session_policy("sess-persist", policy.clone());
            assert_eq!(
                store.scrub_inbound_text("sess-persist", "debug_dump", sk_secret),
                sk_secret
            );
            assert_eq!(
                store.scrub_inbound_text("sess-persist", "read_file", "plain non-secret text"),
                "plain non-secret text"
            );

            let sk_handle = store.scrub_inbound_text("sess-persist", "read_file", sk_secret);
            let gh_handle = store.scrub_inbound_text("sess-persist", "read_file", gh_secret);
            let aws_handle = store.scrub_inbound_text("sess-persist", "read_file", aws_secret);
            let custom_handle =
                store.scrub_inbound_text("sess-persist", "read_file", custom_secret);
            let _other_handle = store.scrub_inbound_text("sess-other", "read_file", other_secret);

            let combined = format!("{sk_secret} {custom_secret} {sk_secret}");
            assert_eq!(
                store.scrub_inbound_text("sess-persist", "read_file", &combined),
                format!("{sk_handle} {custom_handle} {sk_handle}")
            );

            let old_max_id = store
                .status_snapshot("sess-persist")
                .into_iter()
                .chain(store.status_snapshot("sess-other"))
                .filter_map(|summary| parse_handle_id(&summary.handle))
                .max()
                .expect("max handle id");

            (sk_handle, gh_handle, aws_handle, custom_handle, old_max_id)
        };

        for secret in [
            sk_secret,
            gh_secret,
            aws_secret,
            custom_secret,
            other_secret,
        ] {
            assert_db_files_lack_secret(dir, secret);
        }

        let db = StateDb::open(dir).expect("open db");
        let rows = db
            .with_conn(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT masked_digest, secret_digest, nonce, ciphertext FROM vault_handles",
                )?;
                let mapped = stmt.query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, Vec<u8>>(2)?,
                        row.get::<_, Vec<u8>>(3)?,
                    ))
                })?;
                mapped.collect::<rusqlite::Result<Vec<_>>>()
            })
            .expect("query vault_handles");
        assert_eq!(rows.len(), 5);
        let mut nonces = HashSet::new();
        for (masked, digest, nonce, ciphertext) in rows {
            assert!(masked.starts_with("sha256:"));
            assert_eq!(digest.len(), 64);
            assert_ne!(digest, masked);
            assert_eq!(nonce.len(), VAULT_NONCE_LEN);
            assert!(nonces.insert(nonce));
            assert!(ciphertext.len() > 16);
        }
        drop(db);

        let store2 = SessionVaultStore::with_state_dir(dir).expect("reopen store2");
        assert_eq!(store2.session_policy("sess-persist"), policy);
        assert!(store2.rule_names().contains(&"corp_token".to_string()));

        let mut payload = json!({
            "sk": sk_handle,
            "nested": [gh_handle, aws_handle, { "custom": custom_handle }],
        });
        assert_eq!(
            store2.rehydrate_outbound_json("sess-persist", &mut payload),
            4
        );
        assert_eq!(payload["sk"], json!(sk_secret));
        assert_eq!(payload["nested"][0], json!(gh_secret));
        assert_eq!(payload["nested"][1], json!(aws_secret));
        assert_eq!(payload["nested"][2]["custom"], json!(custom_secret));

        let mut cross_session = json!({ "sk": sk_handle });
        assert_eq!(
            store2.rehydrate_outbound_json("sess-other", &mut cross_session),
            0
        );
        assert_eq!(cross_session["sk"], json!(sk_handle));

        assert_eq!(
            store2.scrub_inbound_text("sess-persist", "read_file", sk_secret),
            sk_handle
        );
        let next_handle = store2.scrub_inbound_text("sess-persist", "read_file", next_secret);
        let next_id = parse_handle_id(&next_handle).expect("parse next handle id");
        assert!(
            next_id > old_max_id,
            "expected restarted handle id {next_id} > {old_max_id}"
        );
        assert_eq!(store2.migrate_session("sess-persist", "sess-migrated"), 5);
        drop(store2);

        let store3 = SessionVaultStore::with_state_dir(dir).expect("reopen store3");
        let mut migrated_payload = json!({ "sk": sk_handle, "next": next_handle });
        assert_eq!(
            store3.rehydrate_outbound_json("sess-migrated", &mut migrated_payload),
            2
        );
        assert_eq!(migrated_payload["sk"], json!(sk_secret));
        assert_eq!(migrated_payload["next"], json!(next_secret));
        assert_eq!(store3.session_policy("sess-migrated"), policy);

        store3.clear_session("sess-persist");
        drop(store3);

        let store4 = SessionVaultStore::with_state_dir(dir).expect("reopen store4");
        assert!(store4.status_snapshot("sess-persist").is_empty());
        assert_eq!(
            store4.session_policy("sess-persist"),
            SessionVaultPolicy::default()
        );
        assert_eq!(store4.status_snapshot("sess-migrated").len(), 5);
        assert!(store4.rule_names().contains(&"corp_token".to_string()));
    }

    #[test]
    fn persistent_vault_exceeds_4096_handle_limit_and_rehydrates() {
        let tmp = tempdir().expect("tempdir");
        let dir = tmp.path();
        let total = 4200usize;

        let store = SessionVaultStore::with_state_dir(dir).expect("open store");
        let mut handles = Vec::with_capacity(total);
        let mut seen = HashSet::with_capacity(total);
        for idx in 0..total {
            let secret = format!("sk-bulk-{idx:020}");
            let handle = store.scrub_inbound_text("sess-bulk", "read_file", &secret);
            assert!(
                handle.starts_with(HANDLE_PREFIX),
                "unexpected handle format at {idx}: {handle}"
            );
            assert_eq!(handle.len(), HANDLE_PREFIX.len() + HANDLE_HEX_WIDTH);
            assert!(!handle.contains("OVERFLOW"));
            assert!(seen.insert(handle.clone()), "duplicate handle at {idx}");
            handles.push((secret, handle));
        }

        let mut payload = Value::Array(
            handles
                .iter()
                .map(|(_, handle)| Value::String(handle.clone()))
                .collect(),
        );
        assert_eq!(
            store.rehydrate_outbound_json("sess-bulk", &mut payload),
            total
        );
        let arr = payload.as_array().expect("array");
        for (idx, (secret, _)) in handles.iter().enumerate() {
            assert_eq!(arr[idx].as_str(), Some(secret.as_str()));
        }
        drop(store);

        let reopened = SessionVaultStore::with_state_dir(dir).expect("reopen store");
        assert_eq!(reopened.status_snapshot("sess-bulk").len(), total);
        let mut edge_payload = json!({
            "first": handles[0].1,
            "last": handles[total - 1].1,
        });
        assert_eq!(
            reopened.rehydrate_outbound_json("sess-bulk", &mut edge_payload),
            2
        );
        assert_eq!(edge_payload["first"], json!(handles[0].0));
        assert_eq!(edge_payload["last"], json!(handles[total - 1].0));

        let extra_handle =
            reopened.scrub_inbound_text("sess-bulk", "read_file", "sk-bulk-99999999999999999999");
        assert!(
            parse_handle_id(&extra_handle).expect("extra id")
                > parse_handle_id(&handles[total - 1].1).expect("last id")
        );
    }

    #[test]
    fn negative_anchors_reject_tampered_ciphertext_and_cross_session_forgery() {
        // Tampered ciphertext must fail AEAD authentication on reload.
        let tampered_dir = tempdir().expect("tampered tempdir");
        let secret = "sk-tamper-0123456789abcdefghijk";
        let store = SessionVaultStore::with_state_dir(tampered_dir.path()).expect("open store");
        let victim_handle = store.scrub_inbound_text("victim", "read_file", secret);
        let mut forged = json!({ "token": victim_handle });
        assert_eq!(store.rehydrate_outbound_json("attacker", &mut forged), 0);
        assert_eq!(forged["token"], json!(victim_handle));
        assert_eq!(
            store.find_unresolved_handles("attacker", "write_file", &forged),
            vec![victim_handle.clone()]
        );
        drop(store);

        let db = StateDb::open(tampered_dir.path()).expect("open db");
        db.with_tx(|tx| {
            let mut ct: Vec<u8> = tx.query_row(
                "SELECT ciphertext FROM vault_handles WHERE session_id = 'victim' AND handle = ?1",
                params![victim_handle],
                |row| row.get(0),
            )?;
            ct[0] ^= 0xFF;
            tx.execute(
                "UPDATE vault_handles SET ciphertext = ?1 WHERE session_id = 'victim' AND handle = ?2",
                params![ct, victim_handle],
            )?;
            Ok(())
        })
        .expect("tamper ciphertext");
        drop(db);

        let err = SessionVaultStore::with_state_dir(tampered_dir.path())
            .expect_err("tampered ciphertext must fail reload");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(
            err.to_string().contains("authentication failed"),
            "unexpected error: {err}"
        );

        // Copying a row into another session must fail AAD verification on reload.
        let forgery_dir = tempdir().expect("forgery tempdir");
        let store = SessionVaultStore::with_state_dir(forgery_dir.path()).expect("open store");
        let _handle = store.scrub_inbound_text("victim", "read_file", secret);
        drop(store);

        let db = StateDb::open(forgery_dir.path()).expect("open db");
        db.with_tx(|tx| {
            tx.execute(
                "INSERT INTO vault_handles
                    (session_id, handle, rule, masked_digest, secret_digest, nonce, ciphertext, created_at)
                 SELECT 'attacker', handle, rule, masked_digest, secret_digest, nonce, ciphertext, created_at
                 FROM vault_handles WHERE session_id = 'victim'",
                [],
            )?;
            Ok(())
        })
        .expect("forge cross-session row");
        drop(db);

        let err = SessionVaultStore::with_state_dir(forgery_dir.path())
            .expect_err("cross-session row forgery must fail reload");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(
            err.to_string().contains("authentication failed"),
            "unexpected error: {err}"
        );

        // Invalid vault.key length must be rejected without overwriting.
        let bad_key_dir = tempdir().expect("bad key tempdir");
        fs::write(bad_key_dir.path().join(VAULT_KEY_FILENAME), [7u8; 16]).expect("write bad key");
        let err = SessionVaultStore::with_state_dir(bad_key_dir.path())
            .expect_err("invalid key length must fail");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn regex_set_preserves_multi_secret_order_and_custom_rules() {
        let vault = SessionVaultStore::new();
        vault
            .add_custom_pattern(VaultPatternSpec {
                name: "post_handle_tag".to_string(),
                pattern: r"TAG:\$MOLTEN_VAULT_[0-9A-F]{16}".to_string(),
            })
            .expect("add custom pattern");

        let pem = "-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0\n-----END PRIVATE KEY-----";
        let url = "https://alice:supersecret@example.com/api";
        let sk = "sk-order-0123456789abcdefghijk";
        let gh = concat!("ghp_", "abcdef0123456789abcdef012345");
        let input = format!("{pem} | {url} | TAG:{sk} | {gh}");

        let scrubbed = vault.scrub_inbound_text("sess-order", "read_file", &input);
        assert!(!scrubbed.contains("PRIVATE KEY"));
        assert!(!scrubbed.contains("supersecret"));
        assert!(!scrubbed.contains(sk));
        assert!(!scrubbed.contains(gh));
        assert!(!scrubbed.contains("TAG:$MOLTEN_VAULT_"));

        let mut payload = json!({ "text": scrubbed });
        assert_eq!(vault.rehydrate_outbound_json("sess-order", &mut payload), 4);
        // Outer custom rule captured `TAG:<inner sk handle>`, so one pass restores `TAG:<inner>`
        // and a second pass restores the inner `sk` handle.
        assert_eq!(vault.rehydrate_outbound_json("sess-order", &mut payload), 1);
        assert_eq!(payload["text"], json!(input));
    }

    #[test]
    fn vault_key_literal_filename_0600_and_directory_error() {
        let dir = tempdir().expect("tempdir");
        let _vault = SessionVaultStore::with_state_dir(dir.path()).expect("open vault");
        let key_path = dir.path().join("vault.key");
        assert!(key_path.is_file(), "expected literal vault.key file");
        assert_eq!(fs::read(&key_path).expect("read key").len(), 32);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&key_path)
                .expect("metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600, "vault.key must be 0600, got {mode:o}");
        }

        // Directory occupying vault.key must surface a non-NotFound IO error.
        let blocked_dir = tempdir().expect("blocked tempdir");
        let key_as_dir = blocked_dir.path().join("vault.key");
        fs::create_dir(&key_as_dir).expect("create vault.key dir");
        let err = SessionVaultStore::with_state_dir(blocked_dir.path())
            .expect_err("directory at vault.key must fail");
        assert_ne!(err.kind(), io::ErrorKind::NotFound);
        assert!(key_as_dir.is_dir());
    }

    #[test]
    fn fixed_ciphertext_and_aad_domain_vector() {
        let key = [0x11u8; VAULT_KEY_LEN];
        let nonce = [0x22u8; VAULT_NONCE_LEN];
        let cipher = ChaCha20Poly1305::new(Key::from_slice(&key));
        let session_id = "sess-vec";
        let handle = "$MOLTEN_VAULT_0000000000000001";
        let rule = "sk_token";
        let secret = "sk-vector-secret-123456";
        let literal_aad = b"molten-vault-v1\0sess-vec\0$MOLTEN_VAULT_0000000000000001\0sk_token";
        assert_eq!(build_aad(session_id, handle, rule), literal_aad);

        let ct = cipher
            .encrypt(
                Nonce::from_slice(&nonce),
                Payload {
                    msg: secret.as_bytes(),
                    aad: literal_aad,
                },
            )
            .expect("encrypt vector");
        let recovered = decrypt_secret(&cipher, session_id, handle, rule, &nonce, &ct)
            .expect("decrypt matching molten-vault-v1 vector");
        assert_eq!(recovered, secret);

        // Changing the AAD domain prefix must fail decryption.
        let wrong_domain_ct = cipher
            .encrypt(
                Nonce::from_slice(&nonce),
                Payload {
                    msg: secret.as_bytes(),
                    aad: b"molten-vault-v2\0sess-vec\0$MOLTEN_VAULT_0000000000000001\0sk_token",
                },
            )
            .expect("encrypt wrong domain");
        let err = decrypt_secret(&cipher, session_id, handle, rule, &nonce, &wrong_domain_ct)
            .expect_err("wrong AAD domain must fail");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);

        // Changing session/handle/rule or nonce length must fail decryption.
        assert_eq!(
            decrypt_secret(&cipher, "other", handle, rule, &nonce, &ct)
                .expect_err("wrong session")
                .kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            decrypt_secret(&cipher, session_id, handle, "other_rule", &nonce, &ct)
                .expect_err("wrong rule")
                .kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            decrypt_secret(&cipher, session_id, handle, rule, &[0u8; 8], &ct)
                .expect_err("wrong nonce length")
                .kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[test]
    fn debug_output_hides_secret_and_master_key() {
        let dir = tempdir().expect("tempdir");
        let vault = SessionVaultStore::with_state_dir(dir.path()).expect("open vault");
        vault
            .add_custom_pattern(VaultPatternSpec {
                name: "dbg_rule".to_string(),
                pattern: r"DBG_[A-Z0-9]{8}".to_string(),
            })
            .expect("add custom rule");
        let secret = "sk-debug-secret-9876543210";
        let handle = vault.scrub_inbound_text("sess-dbg", "read_file", secret);
        let key_hex: String = fs::read(dir.path().join("vault.key"))
            .expect("read key")
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();

        let rendered = format!("{vault:?}");
        assert!(
            rendered.contains("SessionVaultStore"),
            "unexpected debug: {rendered}"
        );
        assert!(
            rendered.contains("sessions: 1"),
            "unexpected debug: {rendered}"
        );
        assert!(
            rendered.contains("custom_rules: 1"),
            "unexpected debug: {rendered}"
        );
        assert!(
            rendered.contains("persistent: true"),
            "unexpected debug: {rendered}"
        );
        assert!(!rendered.contains(secret));
        assert!(!rendered.contains(&handle));
        assert!(!rendered.contains(&key_hex));
    }

    #[test]
    fn clear_all_clears_memory_and_db_across_restart() {
        let dir = tempdir().expect("tempdir");
        let secret_a = "sk-clear-all-alpha-1234567890";
        let secret_b = "CUST_CLEARALL99";
        let (handle_a, handle_b) = {
            let vault = SessionVaultStore::with_state_dir(dir.path()).expect("open vault");
            vault
                .add_custom_pattern(VaultPatternSpec {
                    name: "cust_clear".to_string(),
                    pattern: r"CUST_[A-Z0-9]{10}".to_string(),
                })
                .expect("add custom rule");
            vault.set_session_policy(
                "sess-a",
                SessionVaultPolicy {
                    enabled: true,
                    exempt_tools: vec!["bash".to_string()],
                },
            );
            let ha = vault.scrub_inbound_text("sess-a", "read_file", secret_a);
            let hb = vault.scrub_inbound_text("sess-b", "read_file", secret_b);
            vault.clear_all();

            assert!(vault.status_snapshot("sess-a").is_empty());
            assert!(vault.status_snapshot("sess-b").is_empty());
            assert_eq!(
                vault.session_policy("sess-a"),
                SessionVaultPolicy::default()
            );
            assert!(vault.rule_names().iter().any(|r| r == "cust_clear"));
            let mut probe = json!({ "a": ha, "b": hb });
            assert_eq!(vault.rehydrate_outbound_json("sess-a", &mut probe), 0);
            assert_eq!(vault.rehydrate_outbound_json("sess-b", &mut probe), 0);
            (ha, hb)
        };

        let db = StateDb::open(dir.path()).expect("open db");
        let (handles_count, policies_count, rules_count): (i64, i64, i64) = db
            .with_conn(|conn| {
                Ok((
                    conn.query_row("SELECT COUNT(*) FROM vault_handles", [], |r| r.get(0))?,
                    conn.query_row("SELECT COUNT(*) FROM vault_policies", [], |r| r.get(0))?,
                    conn.query_row("SELECT COUNT(*) FROM vault_custom_rules", [], |r| r.get(0))?,
                ))
            })
            .expect("count rows");
        assert_eq!((handles_count, policies_count, rules_count), (0, 0, 1));

        let restarted = SessionVaultStore::with_state_dir(dir.path()).expect("reopen vault");
        assert!(restarted.status_snapshot("sess-a").is_empty());
        assert!(restarted.status_snapshot("sess-b").is_empty());
        assert!(restarted.rule_names().iter().any(|r| r == "cust_clear"));
        let mut probe = json!({ "a": handle_a, "b": handle_b });
        assert_eq!(restarted.rehydrate_outbound_json("sess-a", &mut probe), 0);
        assert_eq!(restarted.rehydrate_outbound_json("sess-b", &mut probe), 0);
    }

    #[test]
    fn trigger_failures_do_not_corrupt_memory_or_split_on_restart() {
        let dir = tempdir().expect("tempdir");
        let vault = SessionVaultStore::with_state_dir(dir.path()).expect("open vault");
        let db = StateDb::open(dir.path()).expect("open db");

        // 1. BEFORE INSERT failure on vault_handles and vault_policies.
        db.with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER fail_vh_ins BEFORE INSERT ON vault_handles
                 BEGIN SELECT RAISE(ABORT, 'block_handle_ins'); END;
                 CREATE TRIGGER fail_vp_ins BEFORE INSERT ON vault_policies
                 BEGIN SELECT RAISE(ABORT, 'block_policy_ins'); END;",
            )
        })
        .expect("install insert triggers");

        let blocked_secret = "sk-blocked-insert-0123456789";
        let scrubbed = vault.scrub_inbound_text("s1", "read_file", blocked_secret);
        assert!(
            !scrubbed.contains(blocked_secret),
            "must fail closed without leaking plaintext"
        );
        assert!(vault.status_snapshot("s1").is_empty());
        assert_eq!(vault.lock().next_handle_id, 0);

        vault.set_session_policy(
            "s1",
            SessionVaultPolicy {
                enabled: false,
                exempt_tools: vec!["bash".to_string()],
            },
        );
        assert_eq!(vault.session_policy("s1"), SessionVaultPolicy::default());

        // 2. Seed valid rows after dropping insert triggers.
        db.with_conn(|conn| {
            conn.execute_batch("DROP TRIGGER fail_vh_ins; DROP TRIGGER fail_vp_ins;")
        })
        .expect("drop insert triggers");
        let secret_s1 = "sk-persisted-one-0123456789";
        let secret_s2 = "sk-persisted-two-0123456789";
        let handle_s1 = vault.scrub_inbound_text("s1", "read_file", secret_s1);
        let handle_s2 = vault.scrub_inbound_text("s2", "read_file", secret_s2);
        let policy_s1 = SessionVaultPolicy {
            enabled: true,
            exempt_tools: vec!["write_file".to_string()],
        };
        vault.set_session_policy("s1", policy_s1.clone());

        // 3. BEFORE UPDATE trigger prevents policy overwrite in memory.
        db.with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER fail_vp_upd BEFORE UPDATE ON vault_policies
                 BEGIN SELECT RAISE(ABORT, 'block_policy_upd'); END;",
            )
        })
        .expect("install update trigger");
        vault.set_session_policy(
            "s1",
            SessionVaultPolicy {
                enabled: false,
                exempt_tools: Vec::new(),
            },
        );
        assert_eq!(vault.session_policy("s1"), policy_s1);

        // 4. BEFORE INSERT trigger prevents migrate_session from mutating memory.
        db.with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER fail_vh_ins2 BEFORE INSERT ON vault_handles
                 BEGIN SELECT RAISE(ABORT, 'block_migrate_ins'); END;",
            )
        })
        .expect("install migrate trigger");
        assert_eq!(vault.migrate_session("s1", "s3"), 0);
        assert!(vault.status_snapshot("s3").is_empty());
        assert!(!vault.lock().sessions.contains_key("s3"));

        // 5. BEFORE DELETE trigger prevents clear_session and clear_all from emptying memory.
        db.with_conn(|conn| {
            conn.execute_batch(
                "DROP TRIGGER fail_vp_upd;
                 DROP TRIGGER fail_vh_ins2;
                 CREATE TRIGGER fail_vh_del BEFORE DELETE ON vault_handles
                 BEGIN SELECT RAISE(ABORT, 'block_handle_del'); END;",
            )
        })
        .expect("install delete trigger");
        vault.clear_session("s1");
        assert_eq!(vault.status_snapshot("s1").len(), 1);
        assert_eq!(vault.session_policy("s1"), policy_s1);

        vault.clear_all();
        assert_eq!(vault.status_snapshot("s1").len(), 1);
        assert_eq!(vault.status_snapshot("s2").len(), 1);

        drop(vault);
        let restarted = SessionVaultStore::with_state_dir(dir.path()).expect("reopen vault");
        assert_eq!(restarted.status_snapshot("s1").len(), 1);
        assert_eq!(restarted.status_snapshot("s2").len(), 1);
        assert!(restarted.status_snapshot("s3").is_empty());
        assert_eq!(restarted.session_policy("s1"), policy_s1);
        let mut p1 = json!({ "v": handle_s1 });
        let mut p2 = json!({ "v": handle_s2 });
        assert_eq!(restarted.rehydrate_outbound_json("s1", &mut p1), 1);
        assert_eq!(restarted.rehydrate_outbound_json("s2", &mut p2), 1);
        assert_eq!(p1["v"], json!(secret_s1));
        assert_eq!(p2["v"], json!(secret_s2));
    }

    #[test]
    fn scrub_falls_back_when_custom_regex_set_is_none() {
        let vault = SessionVaultStore::new();
        vault
            .add_custom_pattern(VaultPatternSpec {
                name: "corp_code".to_string(),
                pattern: r"CORP_[A-Z0-9]{8}".to_string(),
            })
            .expect("add custom rule");
        vault.lock().custom_regex_set = None;

        let custom_only = "CORP_ABCD1234";
        let scrubbed_custom = vault.scrub_inbound_text("sess-fb", "read_file", custom_only);
        assert!(!scrubbed_custom.contains(custom_only));
        let mut p_custom = json!({ "v": scrubbed_custom });
        assert_eq!(vault.rehydrate_outbound_json("sess-fb", &mut p_custom), 1);
        assert_eq!(p_custom["v"], json!(custom_only));

        let mixed = "sk-fallback-0123456789abc and CORP_WXYZ5678";
        let scrubbed_mixed = vault.scrub_inbound_text("sess-fb", "read_file", mixed);
        assert!(!scrubbed_mixed.contains("sk-fallback-0123456789abc"));
        assert!(!scrubbed_mixed.contains("CORP_WXYZ5678"));
        let mut p_mixed = json!({ "v": scrubbed_mixed });
        assert_eq!(vault.rehydrate_outbound_json("sess-fb", &mut p_mixed), 2);
        assert_eq!(p_mixed["v"], json!(mixed));
    }

    #[test]
    fn concurrent_load_or_create_master_key_never_overwrites() {
        use std::sync::Barrier;
        use std::thread;

        let dir = tempdir().expect("tempdir");
        let barrier = Arc::new(Barrier::new(8));
        let mut handles = Vec::new();
        for _ in 0..8 {
            let path = dir.path().to_path_buf();
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                barrier.wait();
                load_or_create_master_key(&path).expect("load or create key")
            }));
        }
        let results: Vec<[u8; VAULT_KEY_LEN]> = handles
            .into_iter()
            .map(|h| h.join().expect("join"))
            .collect();
        let disk_key = fs::read(dir.path().join("vault.key")).expect("read disk vault.key");
        assert_eq!(disk_key.len(), VAULT_KEY_LEN);
        for key in &results {
            assert_eq!(key.as_slice(), disk_key.as_slice());
        }
        // Calling again on an existing key preserves it verbatim.
        assert_eq!(
            load_or_create_master_key(dir.path())
                .expect("reload existing")
                .as_slice(),
            disk_key.as_slice()
        );
        // No temp files remain.
        let entries: Vec<String> = fs::read_dir(dir.path())
            .expect("read_dir")
            .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(entries, vec!["vault.key".to_string()]);
    }

    #[test]
    fn persistent_migrate_into_existing_session_persists_new_handles() {
        let dir = tempdir().expect("tempdir");
        let src_secret = "sk-mig-src-0123456789abcdefgh";
        let dst_secret = "sk-mig-dst-0123456789abcdefgh";
        let src_policy = SessionVaultPolicy {
            enabled: true,
            exempt_tools: vec!["bash".to_string()],
        };
        let dst_policy = SessionVaultPolicy {
            enabled: true,
            exempt_tools: vec!["write_file".to_string()],
        };
        let empty_policy = SessionVaultPolicy {
            enabled: false,
            exempt_tools: vec!["read_file".to_string()],
        };

        let (src_handle, dst_handle) = {
            let store = SessionVaultStore::with_state_dir(dir.path()).expect("open store");
            let src_handle = store.scrub_inbound_text("src", "read_file", src_secret);
            let dst_handle = store.scrub_inbound_text("dst", "read_file", dst_secret);
            assert_eq!(src_handle, "$MOLTEN_VAULT_0000000000000001");
            assert_eq!(dst_handle, "$MOLTEN_VAULT_0000000000000002");
            store.set_session_policy("src", src_policy);
            store.set_session_policy("dst", dst_policy.clone());

            // Target exists with missing handles (target_existed=true, to_persist non-empty).
            assert_eq!(store.migrate_session("src", "dst"), 1);
            assert_eq!(store.session_policy("dst"), dst_policy);
            // Repeat migration (target_existed=true, to_persist empty).
            assert_eq!(store.migrate_session("src", "dst"), 0);

            // Empty source into brand-new target (target_existed=false, to_persist empty).
            store.set_session_policy("empty-src", empty_policy.clone());
            assert_eq!(store.migrate_session("empty-src", "empty-dst"), 0);

            (src_handle, dst_handle)
        };

        let reopened = SessionVaultStore::with_state_dir(dir.path()).expect("reopen store");
        assert_eq!(reopened.status_snapshot("dst").len(), 2);
        assert_eq!(reopened.session_policy("dst"), dst_policy);
        let mut payload = json!({ "src": src_handle, "dst": dst_handle });
        assert_eq!(reopened.rehydrate_outbound_json("dst", &mut payload), 2);
        assert_eq!(payload["src"], json!(src_secret));
        assert_eq!(payload["dst"], json!(dst_secret));

        assert!(reopened.status_snapshot("empty-dst").is_empty());
        assert_eq!(reopened.session_policy("empty-dst"), empty_policy);
    }

    #[test]
    fn scrub_deduplicates_unseen_secret_within_single_call() {
        let vault = SessionVaultStore::new();
        let secret = "sk-same-call-0123456789abcdef";
        let input = format!("{secret} | {secret} | {secret}");
        let scrubbed = vault.scrub_inbound_text("sess-same-call", "read_file", &input);

        let expected_handle = "$MOLTEN_VAULT_0000000000000001";
        assert_eq!(
            scrubbed,
            format!("{expected_handle} | {expected_handle} | {expected_handle}")
        );
        let snapshot = vault.status_snapshot("sess-same-call");
        assert_eq!(snapshot.len(), 1);
        assert_eq!(snapshot[0].handle, expected_handle);
        assert_eq!(
            snapshot[0].handle.len(),
            HANDLE_PREFIX.len() + HANDLE_HEX_WIDTH
        );

        let mut payload = json!({ "text": scrubbed });
        assert_eq!(
            vault.rehydrate_outbound_json("sess-same-call", &mut payload),
            3
        );
        assert_eq!(payload["text"], json!(input));

        // Subsequent distinct secret receives the immediately following handle id.
        let other = "sk-next-call-0123456789abcdef";
        let other_handle = vault.scrub_inbound_text("sess-same-call", "read_file", other);
        assert_eq!(other_handle, "$MOLTEN_VAULT_0000000000000002");
    }
}
