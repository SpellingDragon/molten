//! GitHub-style SSH public-key authentication over standard HTTP/HTTPS.
//!
//! Performs in-memory SSHSIG (`namespace = "molten"`) signature verification and
//! regular local private-key signing with RustCrypto `ssh-key` (falling back to
//! external `ssh-keygen -Y sign` only for `sk-*` security keys, encrypted key
//! files, and `ssh-agent` candidates). Once a client proves possession of a
//! registered SSH private key, the server mints a standard `Bearer` token
//! (`molten_ssh_<hex>`) persisted in the `0600` SQLite `state.db` store for
//! subsequent HTTP/HTTPS and standard MCP requests.

use std::collections::{HashMap, HashSet};
use std::env;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD};
use rand::RngCore;
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::store::{
    StateDb, ensure_dir_0700, home_dir, is_loopback_host, now_ms, set_mode_0600, state_db_path,
    write_bytes_atomic_0600,
};

pub const SSH_AUTH_NAMESPACE: &str = "molten";
pub const SSH_CHALLENGE_PATH: &str = "/v1/auth/ssh/challenge";
pub const SSH_VERIFY_PATH: &str = "/v1/auth/ssh/verify";
pub const SSH_WHOAMI_PATH: &str = "/v1/auth/whoami";
pub const AUTHORIZED_KEYS_FILENAME: &str = "authorized_keys";
pub const SSH_TOKENS_FILENAME: &str = crate::store::STATE_DB_FILENAME;
pub const SSH_ISSUED_TOKENS_FILENAME: &str = crate::store::STATE_DB_FILENAME;
pub const SSH_TOKEN_PREFIX: &str = "molten_ssh_";
pub const DEFAULT_SSH_TOKEN_TTL_SECS: u64 = 0;
pub const DEFAULT_CHALLENGE_TTL_MS: i64 = 60_000;
const PERSISTENT_TOKEN_TTL_MS: i64 = 100 * 365 * 24 * 3600 * 1000;

const MAX_PENDING_CHALLENGES: usize = 1024;
const MAX_ISSUED_TOKENS: usize = 4096;
const MAX_SIGNATURE_BYTES: usize = 16 * 1024;
const TOKEN_REFRESH_LEAD_MS: i64 = 30_000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SshAuthorizedKey {
    pub key_type: String,
    pub key_blob: String,
    pub comment: String,
    pub fingerprint: String,
    pub source: String,
}

impl SshAuthorizedKey {
    pub fn authorized_key_line(&self) -> String {
        if self.comment.is_empty() {
            format!("{} {}", self.key_type, self.key_blob)
        } else {
            format!("{} {} {}", self.key_type, self.key_blob, self.comment)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SshChallengeResponse {
    pub challenge_id: String,
    pub challenge: String,
    pub namespace: String,
    pub expires_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SshVerifyRequest {
    #[serde(alias = "challenge_id")]
    pub challenge_id: String,
    pub signature: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SshTokenResponse {
    pub token: String,
    pub token_type: String,
    pub fingerprint: String,
    pub label: String,
    pub expires_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SshSessionInfo {
    pub fingerprint: String,
    pub label: String,
    pub issued_at_ms: i64,
    pub expires_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthDecision {
    OkLocalKey,
    OkSsh(SshSessionInfo),
    Unauthorized(&'static str),
}

impl AuthDecision {
    pub fn is_ok(&self) -> bool {
        !matches!(self, Self::Unauthorized(_))
    }

    pub fn denial_reason(&self) -> &'static str {
        match self {
            Self::Unauthorized(reason) => reason,
            _ => "",
        }
    }
}

pub fn constant_time_eq_str(a: &str, b: &str) -> bool {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    if ab.len() != bb.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in ab.iter().zip(bb.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

pub fn url_host(url: &str) -> String {
    let rest = url
        .trim()
        .strip_prefix("http://")
        .or_else(|| url.trim().strip_prefix("https://"))
        .unwrap_or(url.trim());
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let host_port = authority.rsplit('@').next().unwrap_or(authority);
    if let Some(bracketed) = host_port.strip_prefix('[') {
        return bracketed
            .split(']')
            .next()
            .unwrap_or("")
            .to_ascii_lowercase();
    }
    host_port
        .split(':')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase()
}

pub fn url_is_non_local(url: &str) -> bool {
    let host = url_host(url);
    !host.is_empty() && !is_loopback_host(Some(&host))
}

pub fn url_origin(url: &str) -> Result<String, String> {
    let trimmed = url.trim();
    let (scheme, rest) = if let Some(rest) = trimmed.strip_prefix("https://") {
        ("https://", rest)
    } else if let Some(rest) = trimmed.strip_prefix("http://") {
        ("http://", rest)
    } else {
        return Err(format!("expected http:// or https:// URL: {trimmed}"));
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("").trim();
    if authority.is_empty() {
        return Err(format!("missing host in URL: {trimmed}"));
    }
    Ok(format!("{scheme}{authority}"))
}

pub fn expand_tilde(raw: &str) -> PathBuf {
    let trimmed = raw.trim();
    if trimmed == "~" {
        return home_dir();
    }
    if let Some(rest) = trimmed
        .strip_prefix("~/")
        .or_else(|| trimmed.strip_prefix("~\\"))
    {
        return home_dir().join(rest);
    }
    PathBuf::from(trimmed)
}

fn is_supported_ssh_key_type(key_type: &str) -> bool {
    matches!(
        key_type,
        "ssh-ed25519"
            | "ssh-rsa"
            | "ecdsa-sha2-nistp256"
            | "ecdsa-sha2-nistp384"
            | "ecdsa-sha2-nistp521"
            | "sk-ssh-ed25519@openssh.com"
            | "sk-ecdsa-sha2-nistp256@openssh.com"
    )
}

pub fn parse_ssh_public_key(line: &str, source: &str) -> Result<SshAuthorizedKey, String> {
    let trimmed = line.trim();
    if trimmed.is_empty() || trimmed.starts_with('#') {
        return Err("empty or comment line".to_string());
    }
    if trimmed.contains('\n') || trimmed.contains('\r') {
        return Err("SSH public key must be a single line".to_string());
    }
    let tokens: Vec<&str> = trimmed.split_whitespace().collect();
    let type_idx = tokens
        .iter()
        .position(|tok| is_supported_ssh_key_type(tok))
        .ok_or_else(|| "unsupported or missing OpenSSH public key type".to_string())?;
    let key_type = tokens[type_idx];
    let key_blob = tokens
        .get(type_idx + 1)
        .copied()
        .ok_or_else(|| "missing base64 key payload".to_string())?;
    let decoded = STANDARD
        .decode(key_blob.as_bytes())
        .map_err(|err| format!("invalid base64 SSH key payload: {err}"))?;
    if decoded.len() < 16 {
        return Err("SSH key payload too short".to_string());
    }
    let digest = Sha256::digest(&decoded);
    let fingerprint = format!("SHA256:{}", STANDARD_NO_PAD.encode(digest));
    let comment = if type_idx + 2 < tokens.len() {
        tokens[type_idx + 2..].join(" ")
    } else if type_idx > 0 {
        tokens[..type_idx].join(" ")
    } else {
        String::new()
    };
    Ok(SshAuthorizedKey {
        key_type: key_type.to_string(),
        key_blob: key_blob.to_string(),
        comment: comment
            .chars()
            .filter(|c| !c.is_control())
            .collect::<String>()
            .trim()
            .to_string(),
        fingerprint,
        source: source.to_string(),
    })
}

pub fn resolve_authorized_keys_path(state_dir: &Path, configured: Option<&str>) -> PathBuf {
    if let Some(custom) = configured.map(str::trim).filter(|s| !s.is_empty()) {
        return expand_tilde(custom);
    }
    state_dir.join(AUTHORIZED_KEYS_FILENAME)
}

pub fn load_authorized_keys(
    state_dir: &Path,
    configured_file: Option<&str>,
    inline_keys: &[String],
) -> Vec<SshAuthorizedKey> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();

    for raw in inline_keys {
        if let Ok(parsed) = parse_ssh_public_key(raw, "config")
            && seen.insert(parsed.fingerprint.clone())
        {
            out.push(parsed);
        }
    }

    let file_path = resolve_authorized_keys_path(state_dir, configured_file);
    if let Ok(contents) = fs::read_to_string(&file_path) {
        let source = file_path.display().to_string();
        for line in contents.lines() {
            if let Ok(parsed) = parse_ssh_public_key(line, &source)
                && seen.insert(parsed.fingerprint.clone())
            {
                out.push(parsed);
            }
        }
    }

    out
}

pub fn add_authorized_key_to_file(
    path: &Path,
    key_or_path: &str,
    label_override: Option<&str>,
) -> Result<(SshAuthorizedKey, bool), String> {
    let input = key_or_path.trim();
    if input.is_empty() {
        return Err("SSH public key or .pub file path must not be empty".to_string());
    }
    let raw_line = if input
        .split_whitespace()
        .next()
        .is_some_and(is_supported_ssh_key_type)
    {
        input.to_string()
    } else {
        let candidate = expand_tilde(input);
        let content = fs::read_to_string(&candidate).map_err(|err| {
            format!(
                "cannot read SSH public key file {}: {err}",
                candidate.display()
            )
        })?;
        content
            .lines()
            .find(|line| {
                let t = line.trim();
                !t.is_empty() && !t.starts_with('#')
            })
            .ok_or_else(|| format!("no SSH public key found in {}", candidate.display()))?
            .to_string()
    };

    let source = path.display().to_string();
    let mut parsed = parse_ssh_public_key(&raw_line, &source)?;
    if let Some(label) = label_override.map(str::trim).filter(|s| !s.is_empty()) {
        parsed.comment = label.chars().filter(|c| !c.is_control()).collect();
    }

    let mut existing = Vec::new();
    let mut found = false;
    if let Ok(contents) = fs::read_to_string(path) {
        for line in contents.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            if let Ok(entry) = parse_ssh_public_key(trimmed, &source) {
                if entry.fingerprint == parsed.fingerprint {
                    found = true;
                    existing.push(parsed.authorized_key_line());
                } else {
                    existing.push(entry.authorized_key_line());
                }
            }
        }
    }
    if !found {
        existing.push(parsed.authorized_key_line());
    }
    let mut payload = existing.join("\n");
    if !payload.is_empty() {
        payload.push('\n');
    }
    write_bytes_atomic_0600(path, payload.as_bytes())
        .map_err(|err| format!("failed to write {}: {err}", path.display()))?;
    Ok((parsed, !found))
}

pub fn remove_authorized_key_from_file(
    path: &Path,
    selector: &str,
) -> Result<Vec<SshAuthorizedKey>, String> {
    let needle = selector.trim();
    if needle.is_empty() {
        return Err("key selector (fingerprint or label) must not be empty".to_string());
    }
    let contents =
        fs::read_to_string(path).map_err(|err| format!("cannot read {}: {err}", path.display()))?;
    let source = path.display().to_string();
    let mut kept = Vec::new();
    let mut removed = Vec::new();
    for line in contents.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let Ok(entry) = parse_ssh_public_key(trimmed, &source) else {
            continue;
        };
        let fp_match = entry.fingerprint == needle
            || entry
                .fingerprint
                .strip_prefix("SHA256:")
                .is_some_and(|raw| raw.starts_with(needle))
            || entry.fingerprint.starts_with(needle);
        let label_match = !entry.comment.is_empty() && entry.comment == needle;
        if fp_match || label_match {
            removed.push(entry);
        } else {
            kept.push(entry.authorized_key_line());
        }
    }
    if removed.is_empty() {
        return Err(format!("no authorized SSH key matched '{needle}'"));
    }
    let mut payload = kept.join("\n");
    if !payload.is_empty() {
        payload.push('\n');
    }
    write_bytes_atomic_0600(path, payload.as_bytes())
        .map_err(|err| format!("failed to update {}: {err}", path.display()))?;
    Ok(removed)
}

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn create(prefix: &str) -> Result<Self, String> {
        let mut rnd = [0u8; 8];
        rand::thread_rng().fill_bytes(&mut rnd);
        let dir = env::temp_dir().join(format!(
            "{prefix}-{}-{}",
            std::process::id(),
            hex::encode(rnd)
        ));
        ensure_dir_0700(&dir)
            .map_err(|err| format!("failed to create temp dir {}: {err}", dir.display()))?;
        Ok(Self { path: dir })
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn write_temp_file_0600(path: &Path, data: &[u8]) -> Result<(), String> {
    let mut file = fs::File::create(path)
        .map_err(|err| format!("failed to create {}: {err}", path.display()))?;
    set_mode_0600(path);
    file.write_all(data)
        .map_err(|err| format!("failed to write {}: {err}", path.display()))?;
    file.flush()
        .map_err(|err| format!("failed to flush {}: {err}", path.display()))?;
    Ok(())
}

/// Reports readiness of SSH authentication verification.
///
/// Server-side SSHSIG verification runs natively in memory via RustCrypto
/// `ssh-key`, so absence of an external `ssh-keygen` binary is not an error.
pub fn ssh_keygen_available() -> Result<String, String> {
    let external = Command::new("ssh-keygen")
        .arg("-?")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok();
    if external {
        let version = Command::new("ssh")
            .arg("-V")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
            .ok()
            .map(|out| {
                let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
                if stderr.is_empty() {
                    String::from_utf8_lossy(&out.stdout).trim().to_string()
                } else {
                    stderr
                }
            })
            .filter(|s| !s.is_empty());
        match version {
            Some(ver) => Ok(format!("built-in ssh-key verifier ready ({ver})")),
            None => Ok("built-in ssh-key verifier ready (ssh-keygen available)".to_string()),
        }
    } else {
        Ok(
            "built-in ssh-key verifier ready (external ssh-keygen optional for sk-*/agent client signing)"
                .to_string(),
        )
    }
}

#[derive(Debug, Clone)]
enum SigningCandidate {
    AgentPubLine { pub_line: String, label: String },
    AgentPubFile { pub_path: PathBuf },
    PrivateKeyFile { key_path: PathBuf },
}

impl SigningCandidate {
    fn label(&self) -> String {
        match self {
            Self::AgentPubLine { label, .. } => format!("ssh-agent:{label}"),
            Self::AgentPubFile { pub_path } => format!("ssh-agent:{}", pub_path.display()),
            Self::PrivateKeyFile { key_path } => key_path.display().to_string(),
        }
    }
}

fn has_ssh_agent() -> bool {
    env::var("SSH_AUTH_SOCK")
        .ok()
        .is_some_and(|v| !v.trim().is_empty())
}

fn list_agent_pubkeys() -> Vec<String> {
    if !has_ssh_agent() {
        return Vec::new();
    }
    let Ok(out) = Command::new("ssh-add")
        .arg("-L")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .output()
    else {
        return Vec::new();
    };
    if !out.status.success() {
        return Vec::new();
    }
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter(|line| parse_ssh_public_key(line, "ssh-agent").is_ok())
        .map(|line| line.trim().to_string())
        .collect()
}

fn discover_signing_candidates(
    ssh_key_hint: Option<&str>,
) -> Result<Vec<SigningCandidate>, String> {
    let env_hint = env::var("MOLTEN_SSH_KEY")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let effective_hint = ssh_key_hint
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or(env_hint);

    if let Some(hint) = effective_hint {
        let path = expand_tilde(&hint);
        if !path.is_file() {
            return Err(format!("SSH key file not found: {}", path.display()));
        }
        let mut out = Vec::new();
        let is_pub = path.extension().and_then(|e| e.to_str()) == Some("pub");
        if is_pub {
            out.push(SigningCandidate::AgentPubFile { pub_path: path });
        } else {
            if has_ssh_agent() {
                let pub_sibling = PathBuf::from(format!("{}.pub", path.display()));
                if pub_sibling.is_file() {
                    out.push(SigningCandidate::AgentPubFile {
                        pub_path: pub_sibling,
                    });
                }
            }
            out.push(SigningCandidate::PrivateKeyFile { key_path: path });
        }
        return Ok(out);
    }

    let mut out = Vec::new();
    let mut seen_fps = HashSet::new();

    for pub_line in list_agent_pubkeys() {
        if let Ok(parsed) = parse_ssh_public_key(&pub_line, "ssh-agent")
            && seen_fps.insert(parsed.fingerprint.clone())
        {
            out.push(SigningCandidate::AgentPubLine {
                label: if parsed.comment.is_empty() {
                    parsed.fingerprint
                } else {
                    parsed.comment
                },
                pub_line,
            });
        }
    }

    let ssh_dir = home_dir().join(".ssh");
    for name in ["id_ed25519", "id_ecdsa", "id_rsa"] {
        let priv_path = ssh_dir.join(name);
        if !priv_path.is_file() {
            continue;
        }
        let pub_path = ssh_dir.join(format!("{name}.pub"));
        if let Ok(pub_raw) = fs::read_to_string(&pub_path)
            && let Some(first_line) = pub_raw
                .lines()
                .find(|l| !l.trim().is_empty() && !l.trim().starts_with('#'))
            && let Ok(parsed) = parse_ssh_public_key(first_line, "file")
            && seen_fps.contains(&parsed.fingerprint)
        {
            continue;
        }
        out.push(SigningCandidate::PrivateKeyFile {
            key_path: priv_path,
        });
    }

    if out.is_empty() {
        return Err(
            "no SSH signing key found (check ssh-agent, ~/.ssh/id_ed25519, ~/.ssh/id_rsa, or pass --ssh-key)"
                .to_string(),
        );
    }
    Ok(out)
}

fn try_sign_private_key_in_memory(
    challenge: &str,
    key_path: &Path,
) -> Option<Result<String, String>> {
    let raw_bytes = fs::read(key_path).ok()?;
    let priv_key = ssh_key::PrivateKey::from_openssh(&raw_bytes).ok()?;
    let key_data = priv_key.public_key().key_data();
    if priv_key.is_encrypted() || key_data.is_sk_ed25519() || key_data.is_sk_ecdsa_p256() {
        return None;
    }
    let sig = priv_key
        .sign(
            SSH_AUTH_NAMESPACE,
            ssh_key::HashAlg::Sha512,
            challenge.as_bytes(),
        )
        .ok()?;
    Some(
        sig.to_pem(ssh_key::LineEnding::LF)
            .map_err(|err| format!("failed to encode SSH signature: {err}")),
    )
}

fn run_ssh_keygen_sign(
    challenge: &str,
    identity_file: &Path,
    use_agent: bool,
) -> Result<String, String> {
    let mut cmd = Command::new("ssh-keygen");
    cmd.args(["-Y", "sign"]);
    if use_agent {
        cmd.arg("-U");
    }
    cmd.arg("-f")
        .arg(identity_file)
        .args(["-n", SSH_AUTH_NAMESPACE])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if !use_agent {
        // Prevent ssh-keygen from blocking on a TTY passphrase prompt for encrypted keys.
        cmd.env("SSH_ASKPASS_REQUIRE", "force")
            .env("SSH_ASKPASS", "/usr/bin/false");
    }
    let mut child = cmd
        .spawn()
        .map_err(|err| format!("failed to spawn ssh-keygen -Y sign: {err}"))?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin
            .write_all(challenge.as_bytes())
            .map_err(|err| format!("failed to write challenge to ssh-keygen: {err}"))?;
    }
    let out = child
        .wait_with_output()
        .map_err(|err| format!("failed waiting for ssh-keygen -Y sign: {err}"))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
        return Err(format!("ssh-keygen -Y sign failed: {stderr}"));
    }
    let sig = String::from_utf8(out.stdout)
        .map_err(|err| format!("ssh-keygen produced non-UTF-8 signature: {err}"))?;
    if !sig.contains("-----BEGIN SSH SIGNATURE-----") {
        return Err("ssh-keygen did not emit an SSH signature block".to_string());
    }
    Ok(sig)
}

fn sign_with_candidate(challenge: &str, candidate: &SigningCandidate) -> Result<String, String> {
    match candidate {
        SigningCandidate::AgentPubLine { pub_line, .. } => {
            let tmp = TempDirGuard::create("molten-ssh-sign")?;
            let pub_file = tmp.path().join("identity.pub");
            write_temp_file_0600(&pub_file, format!("{pub_line}\n").as_bytes())?;
            run_ssh_keygen_sign(challenge, &pub_file, true)
        }
        SigningCandidate::AgentPubFile { pub_path } => {
            run_ssh_keygen_sign(challenge, pub_path, true)
        }
        SigningCandidate::PrivateKeyFile { key_path } => {
            if let Some(result) = try_sign_private_key_in_memory(challenge, key_path) {
                return result;
            }
            run_ssh_keygen_sign(challenge, key_path, false)
        }
    }
}

pub fn sign_challenge_with_ssh_keygen(
    challenge: &str,
    ssh_key_hint: Option<&str>,
) -> Result<String, String> {
    let candidates = discover_signing_candidates(ssh_key_hint)?;
    let mut last_err = String::new();
    for candidate in &candidates {
        match sign_with_candidate(challenge, candidate) {
            Ok(sig) => return Ok(sig),
            Err(err) => last_err = format!("{} ({err})", candidate.label()),
        }
    }
    Err(format!("SSH signing failed: {last_err}"))
}

/// Verifies an SSHSIG PEM signature in memory against `authorized_keys`.
pub fn verify_ssh_signature(
    challenge: &str,
    signature: &str,
    authorized_keys: &[SshAuthorizedKey],
) -> Result<SshAuthorizedKey, String> {
    if authorized_keys.is_empty() {
        return Err("no authorized SSH keys configured on server".to_string());
    }
    if challenge.is_empty() {
        return Err("empty challenge".to_string());
    }
    if signature.len() > MAX_SIGNATURE_BYTES
        || !signature.contains("-----BEGIN SSH SIGNATURE-----")
        || !signature.contains("-----END SSH SIGNATURE-----")
    {
        return Err("invalid SSH signature format".to_string());
    }

    let sig = ssh_key::SshSig::from_pem(signature.as_bytes())
        .map_err(|_| "invalid SSH signature format".to_string())?;
    if sig.namespace() != SSH_AUTH_NAMESPACE {
        return Err("SSH signature verification failed".to_string());
    }

    let mut matched: Option<(SshAuthorizedKey, ssh_key::PublicKey)> = None;
    for key in authorized_keys {
        let line = format!("{} {}", key.key_type, key.key_blob);
        if let Ok(pub_key) = ssh_key::PublicKey::from_openssh(&line)
            && pub_key.key_data() == sig.public_key()
        {
            matched = Some((key.clone(), pub_key));
            break;
        }
    }
    let Some((authorized, pub_key)) = matched else {
        return Err("SSH key is not in authorized_keys".to_string());
    };

    pub_key
        .verify(SSH_AUTH_NAMESPACE, challenge.as_bytes(), &sig)
        .map_err(|_| "SSH signature verification failed".to_string())?;
    Ok(authorized)
}

/// Legacy symbol preserved for downstream compatibility; delegates to [`verify_ssh_signature`].
pub fn verify_signature_with_ssh_keygen(
    challenge: &str,
    signature: &str,
    authorized_keys: &[SshAuthorizedKey],
) -> Result<SshAuthorizedKey, String> {
    verify_ssh_signature(challenge, signature, authorized_keys)
}

#[derive(Debug, Clone)]
struct PendingChallenge {
    challenge: String,
    expires_at_ms: i64,
}

#[derive(Default)]
struct VerifierState {
    challenges: HashMap<String, PendingChallenge>,
    tokens: HashMap<String, SshSessionInfo>,
}

/// Server-side SSH public-key challenge-response verifier and Bearer token issuer.
pub struct SshAuthVerifier {
    state_dir: PathBuf,
    authorized_keys_file: Option<String>,
    inline_authorized_keys: Vec<String>,
    token_ttl_ms: Option<i64>,
    enforce_ssh_always: bool,
    static_key: String,
    state: Mutex<VerifierState>,
}

fn trim_tokens_to_limit(tokens: &mut HashMap<String, SshSessionInfo>) -> Vec<String> {
    if tokens.len() <= MAX_ISSUED_TOKENS {
        return Vec::new();
    }
    let mut ordered: Vec<(String, i64)> = tokens
        .iter()
        .map(|(tok, info)| (tok.clone(), info.expires_at_ms))
        .collect();
    // Match SQLite eviction order: ORDER BY expires_at_ms DESC, token DESC LIMIT MAX_ISSUED_TOKENS.
    ordered.sort_by(|(ta, ea), (tb, eb)| eb.cmp(ea).then_with(|| tb.cmp(ta)));
    let evicted: Vec<String> = ordered
        .into_iter()
        .skip(MAX_ISSUED_TOKENS)
        .map(|(tok, _)| tok)
        .collect();
    for tok in &evicted {
        tokens.remove(tok);
    }
    evicted
}

fn load_issued_tokens(
    state_dir: &Path,
    authorized_keys_file: Option<&str>,
    inline_authorized_keys: &[String],
) -> VerifierState {
    let now = now_ms();
    let authorized: HashSet<String> =
        load_authorized_keys(state_dir, authorized_keys_file, inline_authorized_keys)
            .into_iter()
            .map(|key| key.fingerprint)
            .collect();
    let Ok(db) = StateDb::open(state_dir) else {
        return VerifierState::default();
    };
    let rows = db
        .with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT token, fingerprint, label, issued_at_ms, expires_at_ms
                 FROM ssh_issued_tokens",
            )?;
            let mapped = stmt.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    SshSessionInfo {
                        fingerprint: row.get(1)?,
                        label: row.get(2)?,
                        issued_at_ms: row.get(3)?,
                        expires_at_ms: row.get(4)?,
                    },
                ))
            })?;
            mapped.collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap_or_default();

    let mut tokens: HashMap<String, SshSessionInfo> = HashMap::new();
    let mut stale_tokens: Vec<String> = Vec::new();
    for (token, session) in rows {
        if session.expires_at_ms > now && authorized.contains(&session.fingerprint) {
            tokens.insert(token, session);
        } else {
            stale_tokens.push(token);
        }
    }
    stale_tokens.extend(trim_tokens_to_limit(&mut tokens));
    if !stale_tokens.is_empty() {
        let _ = db.with_tx(|tx| {
            let mut stmt = tx.prepare("DELETE FROM ssh_issued_tokens WHERE token = ?1")?;
            for token in &stale_tokens {
                stmt.execute(params![token])?;
            }
            Ok(())
        });
    }
    VerifierState {
        challenges: HashMap::new(),
        tokens,
    }
}

impl SshAuthVerifier {
    pub fn new(
        state_dir: PathBuf,
        authorized_keys_file: Option<String>,
        inline_authorized_keys: Vec<String>,
        token_ttl_secs: u64,
        enforce_ssh_always: bool,
        static_key: String,
    ) -> Self {
        let token_ttl_ms = (token_ttl_secs > 0)
            .then(|| i64::try_from(token_ttl_secs.saturating_mul(1000)).unwrap_or(i64::MAX));
        let state = load_issued_tokens(
            &state_dir,
            authorized_keys_file.as_deref(),
            &inline_authorized_keys,
        );
        Self {
            state_dir,
            authorized_keys_file,
            inline_authorized_keys,
            token_ttl_ms,
            enforce_ssh_always,
            static_key,
            state: Mutex::new(state),
        }
    }

    fn persist_issued_token_insert(
        &self,
        token: &str,
        info: &SshSessionInfo,
        now: i64,
    ) -> Result<(), String> {
        let db = StateDb::open(&self.state_dir)
            .map_err(|err| format!("failed to open state db for SSH token persistence: {err}"))?;
        db.with_tx(|tx| {
            tx.execute(
                "DELETE FROM ssh_issued_tokens WHERE expires_at_ms <= ?1",
                params![now],
            )?;
            tx.execute(
                "INSERT INTO ssh_issued_tokens (token, fingerprint, label, issued_at_ms, expires_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(token) DO UPDATE SET
                     fingerprint = excluded.fingerprint,
                     label = excluded.label,
                     issued_at_ms = excluded.issued_at_ms,
                     expires_at_ms = excluded.expires_at_ms",
                params![
                    token,
                    info.fingerprint,
                    info.label,
                    info.issued_at_ms,
                    info.expires_at_ms
                ],
            )?;
            tx.execute(
                "DELETE FROM ssh_issued_tokens
                 WHERE token NOT IN (
                     SELECT token FROM ssh_issued_tokens
                     ORDER BY expires_at_ms DESC, token DESC
                     LIMIT ?1
                 )",
                params![i64::try_from(MAX_ISSUED_TOKENS).unwrap_or(i64::MAX)],
            )?;
            Ok(())
        })
        .map_err(|err| format!("failed to persist issued SSH token: {err}"))
    }

    fn prune_expired_issued_tokens(&self, now: i64) {
        if let Ok(db) = StateDb::open(&self.state_dir) {
            let _ = db.with_tx(|tx| {
                tx.execute(
                    "DELETE FROM ssh_issued_tokens WHERE expires_at_ms <= ?1",
                    params![now],
                )?;
                Ok(())
            });
        }
    }

    fn delete_revoked_issued_tokens(&self, token: &str, fingerprint: &str) {
        if let Ok(db) = StateDb::open(&self.state_dir) {
            let _ = db.with_tx(|tx| {
                tx.execute(
                    "DELETE FROM ssh_issued_tokens WHERE token = ?1 OR fingerprint = ?2",
                    params![token, fingerprint],
                )?;
                Ok(())
            });
        }
    }

    pub fn enforce_ssh_always(&self) -> bool {
        self.enforce_ssh_always
    }

    pub fn authorized_keys_path(&self) -> PathBuf {
        resolve_authorized_keys_path(&self.state_dir, self.authorized_keys_file.as_deref())
    }

    pub fn list_authorized_keys(&self) -> Vec<SshAuthorizedKey> {
        load_authorized_keys(
            &self.state_dir,
            self.authorized_keys_file.as_deref(),
            &self.inline_authorized_keys,
        )
    }

    pub fn issue_challenge(&self) -> SshChallengeResponse {
        let now = now_ms();
        let expires_at_ms = now + DEFAULT_CHALLENGE_TTL_MS;
        let mut id_bytes = [0u8; 16];
        let mut nonce_bytes = [0u8; 32];
        rand::thread_rng().fill_bytes(&mut id_bytes);
        rand::thread_rng().fill_bytes(&mut nonce_bytes);
        let challenge_id = format!("chg_{}", hex::encode(id_bytes));
        let nonce = hex::encode(nonce_bytes);
        let challenge = format!("molten-ssh-auth:v1:{challenge_id}:{nonce}:{now}");

        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.challenges.retain(|_, c| c.expires_at_ms > now);
        if guard.challenges.len() >= MAX_PENDING_CHALLENGES
            && let Some(oldest_key) = guard
                .challenges
                .iter()
                .min_by_key(|(_, c)| c.expires_at_ms)
                .map(|(k, _)| k.clone())
        {
            guard.challenges.remove(&oldest_key);
        }
        guard.challenges.insert(
            challenge_id.clone(),
            PendingChallenge {
                challenge: challenge.clone(),
                expires_at_ms,
            },
        );

        SshChallengeResponse {
            challenge_id,
            challenge,
            namespace: SSH_AUTH_NAMESPACE.to_string(),
            expires_at_ms,
        }
    }

    pub async fn verify_challenge(
        self: &Arc<Self>,
        req: SshVerifyRequest,
    ) -> Result<SshTokenResponse, String> {
        let now = now_ms();
        let challenge_id = req.challenge_id.trim().to_string();
        if challenge_id.is_empty() {
            return Err("missing challengeId".to_string());
        }
        let pending = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.challenges.retain(|_, c| c.expires_at_ms > now);
            guard.challenges.remove(&challenge_id)
        };
        let Some(pending) = pending else {
            return Err("unknown or expired SSH challenge".to_string());
        };
        if pending.expires_at_ms <= now {
            return Err("expired SSH challenge".to_string());
        }

        let keys = self.list_authorized_keys();
        let challenge = pending.challenge;
        let signature = req.signature;
        let verified_key = tokio::task::spawn_blocking(move || {
            verify_ssh_signature(&challenge, &signature, &keys)
        })
        .await
        .map_err(|err| format!("SSH verification task failed: {err}"))??;

        let issued_at_ms = now_ms();
        let expires_at_ms = match self.token_ttl_ms {
            Some(ttl_ms) => issued_at_ms.saturating_add(ttl_ms),
            None => issued_at_ms.saturating_add(PERSISTENT_TOKEN_TTL_MS),
        };
        let mut tok_bytes = [0u8; 32];
        rand::thread_rng().fill_bytes(&mut tok_bytes);
        let token = format!("{SSH_TOKEN_PREFIX}{}", hex::encode(tok_bytes));
        let label = if verified_key.comment.is_empty() {
            verified_key.fingerprint.clone()
        } else {
            verified_key.comment.clone()
        };
        let info = SshSessionInfo {
            fingerprint: verified_key.fingerprint.clone(),
            label: label.clone(),
            issued_at_ms,
            expires_at_ms,
        };

        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.tokens.retain(|_, t| t.expires_at_ms > issued_at_ms);
        self.persist_issued_token_insert(&token, &info, issued_at_ms)?;
        guard.tokens.insert(token.clone(), info);
        let _ = trim_tokens_to_limit(&mut guard.tokens);

        Ok(SshTokenResponse {
            token,
            token_type: "Bearer".to_string(),
            fingerprint: verified_key.fingerprint,
            label,
            expires_at_ms,
        })
    }

    pub fn validate_ssh_token(&self, token: &str) -> Option<SshSessionInfo> {
        if !token.starts_with(SSH_TOKEN_PREFIX) {
            return None;
        }
        let now = now_ms();
        let session = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let before = guard.tokens.len();
            guard.tokens.retain(|_, t| t.expires_at_ms > now);
            let pruned = guard.tokens.len() != before;
            let session = guard.tokens.get(token).cloned();
            if pruned {
                self.prune_expired_issued_tokens(now);
            }
            session
        }?;
        // Revoke immediately if the signing key was removed from authorized_keys.
        let still_authorized = self
            .list_authorized_keys()
            .iter()
            .any(|k| k.fingerprint == session.fingerprint);
        if !still_authorized {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let before = guard.tokens.len();
            guard
                .tokens
                .retain(|tok, info| tok != token && info.fingerprint != session.fingerprint);
            if guard.tokens.len() != before {
                self.delete_revoked_issued_tokens(token, &session.fingerprint);
            }
            return None;
        }
        Some(session)
    }

    pub fn authorize_token(&self, token: Option<&str>, is_non_local_request: bool) -> AuthDecision {
        let Some(raw) = token.map(str::trim).filter(|t| !t.is_empty()) else {
            if self.enforce_ssh_always || is_non_local_request {
                return AuthDecision::Unauthorized(
                    "ssh authentication required for non-local access",
                );
            }
            return AuthDecision::Unauthorized("unauthorized");
        };

        if let Some(info) = self.validate_ssh_token(raw) {
            return AuthDecision::OkSsh(info);
        }

        if self.enforce_ssh_always || is_non_local_request {
            return AuthDecision::Unauthorized("ssh authentication required for non-local access");
        }

        if !self.static_key.is_empty() && constant_time_eq_str(raw, &self.static_key) {
            return AuthDecision::OkLocalKey;
        }

        AuthDecision::Unauthorized("unauthorized")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CachedSshTokenEntry {
    token: String,
    fingerprint: String,
    label: String,
    expires_at_ms: i64,
}

fn cache_key(origin: &str, ssh_key_hint: Option<&str>) -> String {
    match ssh_key_hint.map(str::trim).filter(|s| !s.is_empty()) {
        Some(hint) => format!("{origin}::{hint}"),
        None => origin.to_string(),
    }
}

fn load_cached_token(
    dir: &Path,
    origin: &str,
    ssh_key_hint: Option<&str>,
) -> Option<CachedSshTokenEntry> {
    if !state_db_path(dir).is_file() {
        return None;
    }
    let db = StateDb::open(dir).ok()?;
    let key = cache_key(origin, ssh_key_hint);
    let entry = db
        .with_conn(|conn| {
            conn.query_row(
                "SELECT token, fingerprint, label, expires_at_ms
                 FROM ssh_client_tokens
                 WHERE cache_key = ?1",
                params![key],
                |row| {
                    Ok(CachedSshTokenEntry {
                        token: row.get(0)?,
                        fingerprint: row.get(1)?,
                        label: row.get(2)?,
                        expires_at_ms: row.get(3)?,
                    })
                },
            )
            .optional()
        })
        .ok()??;
    if entry.expires_at_ms > now_ms() + TOKEN_REFRESH_LEAD_MS {
        Some(entry)
    } else {
        None
    }
}

fn save_cached_token(
    dir: &Path,
    origin: &str,
    ssh_key_hint: Option<&str>,
    entry: &CachedSshTokenEntry,
) {
    let Ok(db) = StateDb::open(dir) else {
        return;
    };
    let key = cache_key(origin, ssh_key_hint);
    let now = now_ms();
    let _ = db.with_tx(|tx| {
        tx.execute(
            "DELETE FROM ssh_client_tokens WHERE expires_at_ms <= ?1",
            params![now],
        )?;
        tx.execute(
            "INSERT INTO ssh_client_tokens (cache_key, token, fingerprint, label, expires_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(cache_key) DO UPDATE SET
                 token = excluded.token,
                 fingerprint = excluded.fingerprint,
                 label = excluded.label,
                 expires_at_ms = excluded.expires_at_ms",
            params![
                key,
                entry.token,
                entry.fingerprint,
                entry.label,
                entry.expires_at_ms
            ],
        )?;
        Ok(())
    });
}

fn delete_cached_token(dir: &Path, origin: &str, ssh_key_hint: Option<&str>) {
    if !state_db_path(dir).is_file() {
        return;
    }
    let Ok(db) = StateDb::open(dir) else {
        return;
    };
    let key = cache_key(origin, ssh_key_hint);
    let _ = db.with_tx(|tx| {
        tx.execute(
            "DELETE FROM ssh_client_tokens WHERE cache_key = ?1",
            params![key],
        )?;
        Ok(())
    });
}

/// Executes an SSH public-key challenge-response exchange against `origin_url` over HTTP/HTTPS.
pub async fn authenticate_via_ssh(
    client: &reqwest::Client,
    origin_url: &str,
    ssh_key_hint: Option<&str>,
) -> Result<SshTokenResponse, String> {
    let origin = url_origin(origin_url)?;
    let hint_owned = ssh_key_hint.map(str::to_string);
    let candidates =
        tokio::task::spawn_blocking(move || discover_signing_candidates(hint_owned.as_deref()))
            .await
            .map_err(|err| format!("SSH key discovery failed: {err}"))??;

    let challenge_url = format!("{origin}{SSH_CHALLENGE_PATH}");
    let verify_url = format!("{origin}{SSH_VERIFY_PATH}");
    let mut last_err = String::new();

    for candidate in candidates {
        let ch_resp = client
            .post(&challenge_url)
            .timeout(Duration::from_secs(10))
            .json(&serde_json::json!({}))
            .send()
            .await
            .map_err(|err| {
                format!("SSH auth challenge request to {challenge_url} failed: {err}")
            })?;
        let ch_status = ch_resp.status();
        let ch_text = ch_resp
            .text()
            .await
            .map_err(|err| format!("SSH auth challenge read failed: {err}"))?;
        if !ch_status.is_success() {
            return Err(format!(
                "SSH auth challenge returned HTTP {}: {}",
                ch_status.as_u16(),
                ch_text.trim()
            ));
        }
        let challenge: SshChallengeResponse = serde_json::from_str(&ch_text)
            .map_err(|err| format!("invalid SSH auth challenge response: {err}"))?;

        let challenge_text = challenge.challenge.clone();
        let cand_clone = candidate.clone();
        let sig = match tokio::task::spawn_blocking(move || {
            sign_with_candidate(&challenge_text, &cand_clone)
        })
        .await
        .map_err(|err| format!("SSH sign task failed: {err}"))?
        {
            Ok(sig) => sig,
            Err(err) => {
                last_err = format!("{} ({err})", candidate.label());
                continue;
            }
        };

        let ver_resp = client
            .post(&verify_url)
            .timeout(Duration::from_secs(10))
            .json(&SshVerifyRequest {
                challenge_id: challenge.challenge_id,
                signature: sig,
            })
            .send()
            .await
            .map_err(|err| format!("SSH auth verify request to {verify_url} failed: {err}"))?;
        let ver_status = ver_resp.status();
        let ver_text = ver_resp
            .text()
            .await
            .map_err(|err| format!("SSH auth verify read failed: {err}"))?;
        if ver_status.is_success() {
            let token_resp: SshTokenResponse = serde_json::from_str(&ver_text)
                .map_err(|err| format!("invalid SSH auth verify response: {err}"))?;
            return Ok(token_resp);
        }
        if ver_status.as_u16() == 401 || ver_status.as_u16() == 403 {
            last_err = format!(
                "key {} rejected (HTTP {}): {}",
                candidate.label(),
                ver_status.as_u16(),
                ver_text.trim()
            );
            continue;
        }
        return Err(format!(
            "SSH auth verify returned HTTP {}: {}",
            ver_status.as_u16(),
            ver_text.trim()
        ));
    }

    Err(format!("SSH authentication to {origin} failed: {last_err}"))
}

/// Client-side token manager that automatically uses SSH challenge-response for
/// non-local endpoints (or when explicitly requested) and transparently caches
/// and refreshes short-lived Bearer tokens.
pub struct SshTokenManager {
    origin: String,
    ssh_key_hint: Option<String>,
    fallback_static_key: Option<String>,
    cache_dir: Option<PathBuf>,
    force_ssh: bool,
    cached: Mutex<Option<CachedSshTokenEntry>>,
    refresh_lock: tokio::sync::Mutex<()>,
}

impl SshTokenManager {
    pub fn new(
        target_url: &str,
        ssh_key_hint: Option<String>,
        fallback_static_key: Option<String>,
        cache_dir: Option<PathBuf>,
        force_ssh: bool,
    ) -> Result<Self, String> {
        let origin = url_origin(target_url)?;
        let ssh_key_hint = ssh_key_hint
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let fallback_static_key = fallback_static_key
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        Ok(Self {
            origin,
            ssh_key_hint,
            fallback_static_key,
            cache_dir,
            force_ssh,
            cached: Mutex::new(None),
            refresh_lock: tokio::sync::Mutex::new(()),
        })
    }

    pub fn origin(&self) -> &str {
        &self.origin
    }

    pub fn uses_ssh_by_default(&self) -> bool {
        if self
            .fallback_static_key
            .as_deref()
            .is_some_and(|k| k.starts_with(SSH_TOKEN_PREFIX))
        {
            return false;
        }
        self.force_ssh || self.ssh_key_hint.is_some() || url_is_non_local(&self.origin)
    }

    pub async fn get_token(&self, client: &reqwest::Client) -> Result<String, String> {
        if let Some(key) = self.fallback_static_key.as_deref()
            && (key.starts_with(SSH_TOKEN_PREFIX) || !self.uses_ssh_by_default())
        {
            return Ok(key.to_string());
        }
        if !self.uses_ssh_by_default() {
            return Ok(String::new());
        }
        self.get_or_authenticate_ssh(client, false).await
    }

    pub async fn refresh_via_ssh(&self, client: &reqwest::Client) -> Result<String, String> {
        self.get_or_authenticate_ssh(client, true).await
    }

    pub async fn login_and_cache(
        &self,
        client: &reqwest::Client,
    ) -> Result<SshTokenResponse, String> {
        let _guard = self.refresh_lock.lock().await;
        let resp = authenticate_via_ssh(client, &self.origin, self.ssh_key_hint.as_deref()).await?;
        let entry = CachedSshTokenEntry {
            token: resp.token.clone(),
            fingerprint: resp.fingerprint.clone(),
            label: resp.label.clone(),
            expires_at_ms: resp.expires_at_ms,
        };
        {
            let mut mem = self.cached.lock().unwrap_or_else(|e| e.into_inner());
            *mem = Some(entry.clone());
        }
        if let Some(dir) = &self.cache_dir {
            save_cached_token(dir, &self.origin, self.ssh_key_hint.as_deref(), &entry);
        }
        Ok(resp)
    }

    async fn get_or_authenticate_ssh(
        &self,
        client: &reqwest::Client,
        force_refresh: bool,
    ) -> Result<String, String> {
        let now = now_ms();
        if !force_refresh {
            if let Some(entry) = self
                .cached
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
                && entry.expires_at_ms > now + TOKEN_REFRESH_LEAD_MS
            {
                return Ok(entry.token);
            }
            if let Some(dir) = &self.cache_dir
                && let Some(entry) =
                    load_cached_token(dir, &self.origin, self.ssh_key_hint.as_deref())
            {
                let token = entry.token.clone();
                let mut mem = self.cached.lock().unwrap_or_else(|e| e.into_inner());
                *mem = Some(entry);
                return Ok(token);
            }
        }

        let _guard = self.refresh_lock.lock().await;
        let now = now_ms();
        if !force_refresh {
            if let Some(entry) = self
                .cached
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
                && entry.expires_at_ms > now + TOKEN_REFRESH_LEAD_MS
            {
                return Ok(entry.token);
            }
        } else {
            let mut mem = self.cached.lock().unwrap_or_else(|e| e.into_inner());
            *mem = None;
            if let Some(dir) = &self.cache_dir {
                delete_cached_token(dir, &self.origin, self.ssh_key_hint.as_deref());
            }
        }

        let resp = authenticate_via_ssh(client, &self.origin, self.ssh_key_hint.as_deref()).await?;
        let entry = CachedSshTokenEntry {
            token: resp.token.clone(),
            fingerprint: resp.fingerprint,
            label: resp.label,
            expires_at_ms: resp.expires_at_ms,
        };
        {
            let mut mem = self.cached.lock().unwrap_or_else(|e| e.into_inner());
            *mem = Some(entry.clone());
        }
        if let Some(dir) = &self.cache_dir {
            save_cached_token(dir, &self.origin, self.ssh_key_hint.as_deref(), &entry);
        }
        Ok(resp.token)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ssh_key::{Algorithm, EcdsaCurve, HashAlg, LineEnding, PrivateKey, rand_core::OsRng};
    use tempfile::tempdir;

    fn write_keypair_files(
        dir: &Path,
        name: &str,
        priv_key: &PrivateKey,
    ) -> (PathBuf, PathBuf, SshAuthorizedKey) {
        let priv_path = dir.join(name);
        let pub_path = dir.join(format!("{name}.pub"));
        let priv_pem = priv_key.to_openssh(LineEnding::LF).expect("encode privkey");
        let pub_line = priv_key.public_key().to_openssh().expect("encode pubkey");
        write_bytes_atomic_0600(&priv_path, priv_pem.as_bytes()).expect("write privkey");
        write_bytes_atomic_0600(&pub_path, format!("{pub_line}\n").as_bytes())
            .expect("write pubkey");
        let parsed = parse_ssh_public_key(&pub_line, "test").expect("parse pubkey");
        (priv_path, pub_path, parsed)
    }

    fn generate_ed25519_keypair(dir: &Path, name: &str) -> (PathBuf, PathBuf, PrivateKey) {
        let mut priv_key = PrivateKey::random(&mut OsRng, Algorithm::Ed25519).expect("gen ed25519");
        priv_key.set_comment(format!("{name}@test"));
        let (priv_path, pub_path, _) = write_keypair_files(dir, name, &priv_key);
        (priv_path, pub_path, priv_key)
    }

    fn assert_state_db_0600_without_legacy_json(dir: &Path) {
        let db_path = state_db_path(dir);
        assert!(
            db_path.is_file(),
            "expected state.db at {}",
            db_path.display()
        );
        assert!(
            !dir.join("ssh_issued_tokens.json").exists(),
            "legacy ssh_issued_tokens.json must not be created"
        );
        assert!(
            !dir.join("ssh_tokens.json").exists(),
            "legacy ssh_tokens.json must not be created"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&db_path)
                .expect("metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(
                mode, 0o600,
                "state.db permission must be 0600, got {mode:o}"
            );
        }
    }

    fn issued_token_exists_in_db(dir: &Path, token: &str) -> bool {
        let db = StateDb::open(dir).expect("open state db");
        db.with_conn(|conn| {
            let count: i64 = conn.query_row(
                "SELECT COUNT(*) FROM ssh_issued_tokens WHERE token = ?1",
                params![token],
                |row| row.get(0),
            )?;
            Ok(count > 0)
        })
        .expect("query ssh_issued_tokens")
    }

    fn cached_token_exists_in_db(dir: &Path, origin: &str, hint: Option<&str>) -> bool {
        let db = StateDb::open(dir).expect("open state db");
        let key = cache_key(origin, hint);
        db.with_conn(|conn| {
            let count: i64 = conn.query_row(
                "SELECT COUNT(*) FROM ssh_client_tokens WHERE cache_key = ?1",
                params![key],
                |row| row.get(0),
            )?;
            Ok(count > 0)
        })
        .expect("query ssh_client_tokens")
    }

    #[test]
    fn url_helpers_classify_local_and_non_local_endpoints() {
        assert!(!url_is_non_local("http://127.0.0.1:8318/v1/state"));
        assert!(!url_is_non_local("http://localhost:8318"));
        assert!(!url_is_non_local("http://[::1]:8318/mcp"));
        assert!(url_is_non_local("https://hub.example.com/v1/mcp/control"));
        assert!(url_is_non_local("http://10.0.0.8:8320/mcp"));
        assert_eq!(
            url_origin("https://hub.example.com:8443/v1/mcp/control?x=1").unwrap(),
            "https://hub.example.com:8443"
        );
    }

    #[test]
    fn compat_filename_constants_point_to_state_db_and_doctor_is_native_ready() {
        assert_eq!(SSH_ISSUED_TOKENS_FILENAME, crate::store::STATE_DB_FILENAME);
        assert_eq!(SSH_TOKENS_FILENAME, crate::store::STATE_DB_FILENAME);
        let status = ssh_keygen_available().expect("native verifier must report ready");
        assert!(
            status.contains("built-in ssh-key verifier ready"),
            "unexpected doctor status: {status}"
        );
    }

    fn has_ssh_keygen() -> bool {
        Command::new("ssh-keygen")
            .arg("-?")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok()
    }

    fn generate_rsa_test_key(dir: &Path, name: &str) -> PrivateKey {
        if has_ssh_keygen() {
            let priv_path = dir.join(format!("{name}_seed"));
            let pub_path = dir.join(format!("{name}_seed.pub"));
            let status = Command::new("ssh-keygen")
                .args([
                    "-q", "-t", "rsa", "-b", "2048", "-N", "", "-C", "rsa@test", "-f",
                ])
                .arg(&priv_path)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
            if status.is_ok_and(|s| s.success()) {
                let raw = fs::read(&priv_path).expect("read generated rsa key");
                let _ = fs::remove_file(&priv_path);
                let _ = fs::remove_file(&pub_path);
                return PrivateKey::from_openssh(&raw).expect("parse generated rsa key");
            }
        }
        let rsa_kp = ssh_key::private::RsaKeypair::random(&mut OsRng, 2048).expect("gen rsa 2048");
        let mut rsa_priv = PrivateKey::from(rsa_kp);
        rsa_priv.set_comment("rsa@test");
        rsa_priv
    }

    #[test]
    fn native_sign_and_verify_ed25519_p256_p384_and_rsa() {
        let dir = tempdir().expect("tempdir");
        let rsa_priv = generate_rsa_test_key(dir.path(), "id_rsa");

        let cases = [
            (
                "ed25519",
                PrivateKey::random(&mut OsRng, Algorithm::Ed25519).expect("gen ed25519"),
            ),
            (
                "p256",
                PrivateKey::random(
                    &mut OsRng,
                    Algorithm::Ecdsa {
                        curve: EcdsaCurve::NistP256,
                    },
                )
                .expect("gen p256"),
            ),
            (
                "p384",
                PrivateKey::random(
                    &mut OsRng,
                    Algorithm::Ecdsa {
                        curve: EcdsaCurve::NistP384,
                    },
                )
                .expect("gen p384"),
            ),
            ("rsa", rsa_priv),
        ];

        for (label, priv_key) in &cases {
            let (priv_path, _pub_path, authorized) =
                write_keypair_files(dir.path(), &format!("id_{label}"), priv_key);
            let challenge = format!("molten-ssh-auth:v1:native:{label}");
            let sig = sign_challenge_with_ssh_keygen(&challenge, Some(priv_path.to_str().unwrap()))
                .expect("in-memory sign");
            let verified =
                verify_ssh_signature(&challenge, &sig, std::slice::from_ref(&authorized))
                    .expect("native verify");
            assert_eq!(verified.fingerprint, authorized.fingerprint);
            let compat = verify_signature_with_ssh_keygen(
                &challenge,
                &sig,
                std::slice::from_ref(&authorized),
            )
            .expect("compat verify delegates to native");
            assert_eq!(compat.fingerprint, authorized.fingerprint);
        }
    }

    #[test]
    fn external_ssh_keygen_signature_verifies_natively_when_present() {
        if !has_ssh_keygen() {
            return;
        }
        let dir = tempdir().expect("tempdir");
        let (priv_ed, _pub_ed, priv_key) = generate_ed25519_keypair(dir.path(), "id_interop");
        let pub_line = priv_key.public_key().to_openssh().expect("encode pub");
        let authorized = parse_ssh_public_key(&pub_line, "interop").expect("parse pub");
        let challenge = "molten-ssh-auth:v1:interop:challenge";
        let sig = run_ssh_keygen_sign(challenge, &priv_ed, false).expect("ssh-keygen -Y sign");
        let verified = verify_ssh_signature(challenge, &sig, &[authorized])
            .expect("native verify must accept OpenSSH signature");
        assert_eq!(verified.key_type, "ssh-ed25519");
    }

    #[tokio::test]
    async fn native_verify_rejects_wrong_namespace_tampered_challenge_unauthorized_and_expired() {
        let dir = tempdir().expect("tempdir");
        let (_priv_ok, pub_ok, priv_key) = generate_ed25519_keypair(dir.path(), "id_ok");
        let (_priv_other, _pub_other, other_key) = generate_ed25519_keypair(dir.path(), "id_bad");

        let auth_keys_path = dir.path().join(AUTHORIZED_KEYS_FILENAME);
        let (authorized, _) =
            add_authorized_key_to_file(&auth_keys_path, pub_ok.to_str().unwrap(), Some("ok-mac"))
                .expect("add ok key");
        let challenge = "molten-ssh-auth:v1:neg:anchor";

        // Wrong namespace
        let wrong_ns_sig = priv_key
            .sign("other-ns", HashAlg::Sha512, challenge.as_bytes())
            .expect("sign wrong ns")
            .to_pem(LineEnding::LF)
            .expect("pem wrong ns");
        let err_ns =
            verify_ssh_signature(challenge, &wrong_ns_sig, std::slice::from_ref(&authorized))
                .expect_err("wrong namespace must fail");
        assert_eq!(err_ns, "SSH signature verification failed");

        // Tampered challenge
        let valid_sig = priv_key
            .sign(SSH_AUTH_NAMESPACE, HashAlg::Sha512, challenge.as_bytes())
            .expect("sign valid")
            .to_pem(LineEnding::LF)
            .expect("pem valid");
        let err_chg = verify_ssh_signature(
            "molten-ssh-auth:v1:neg:tampered",
            &valid_sig,
            std::slice::from_ref(&authorized),
        )
        .expect_err("tampered challenge must fail");
        assert_eq!(err_chg, "SSH signature verification failed");

        // Unauthorized public key
        let unauth_sig = other_key
            .sign(SSH_AUTH_NAMESPACE, HashAlg::Sha512, challenge.as_bytes())
            .expect("sign unauth")
            .to_pem(LineEnding::LF)
            .expect("pem unauth");
        let err_unauth =
            verify_ssh_signature(challenge, &unauth_sig, std::slice::from_ref(&authorized))
                .expect_err("unauthorized key must fail");
        assert_eq!(err_unauth, "SSH key is not in authorized_keys");

        // Malformed PEM signature
        let err_fmt = verify_ssh_signature(
            challenge,
            "not-a-signature",
            std::slice::from_ref(&authorized),
        )
        .expect_err("malformed signature must fail");
        assert_eq!(err_fmt, "invalid SSH signature format");

        // Expired challenge
        let verifier = Arc::new(SshAuthVerifier::new(
            dir.path().to_path_buf(),
            None,
            Vec::new(),
            3600,
            false,
            "local-static-secret".to_string(),
        ));
        {
            let mut guard = verifier.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.challenges.insert(
                "chg_expired".to_string(),
                PendingChallenge {
                    challenge: challenge.to_string(),
                    expires_at_ms: now_ms() - 1,
                },
            );
        }
        let err_exp = verifier
            .verify_challenge(SshVerifyRequest {
                challenge_id: "chg_expired".to_string(),
                signature: valid_sig,
            })
            .await
            .expect_err("expired challenge must fail");
        assert!(
            err_exp.contains("expired"),
            "unexpected expired challenge error: {err_exp}"
        );
    }

    #[test]
    fn client_token_cache_persists_in_sqlite_without_json_file() {
        let dir = tempdir().expect("tempdir");
        let origin = "https://hub.example.com";
        let hint = Some("dev-key");
        let entry = CachedSshTokenEntry {
            token: format!("{SSH_TOKEN_PREFIX}cached_test"),
            fingerprint: "SHA256:testfp".to_string(),
            label: "dev-mac".to_string(),
            expires_at_ms: now_ms() + 300_000,
        };
        save_cached_token(dir.path(), origin, hint, &entry);
        assert_state_db_0600_without_legacy_json(dir.path());
        assert!(cached_token_exists_in_db(dir.path(), origin, hint));

        let loaded = load_cached_token(dir.path(), origin, hint).expect("load cached token");
        assert_eq!(loaded.token, entry.token);
        assert_eq!(loaded.fingerprint, entry.fingerprint);

        delete_cached_token(dir.path(), origin, hint);
        assert!(!cached_token_exists_in_db(dir.path(), origin, hint));
        assert!(load_cached_token(dir.path(), origin, hint).is_none());
        assert_state_db_0600_without_legacy_json(dir.path());
    }

    #[tokio::test]
    async fn ssh_challenge_sign_verify_replay_and_revocation_work_end_to_end() {
        let dir = tempdir().expect("tempdir");
        let (priv_ed, pub_ed, _) = generate_ed25519_keypair(dir.path(), "id_ed25519");
        let (priv_other, _pub_other, _) = generate_ed25519_keypair(dir.path(), "id_other");

        let auth_keys_path = dir.path().join(AUTHORIZED_KEYS_FILENAME);
        let (added_key, inserted) =
            add_authorized_key_to_file(&auth_keys_path, pub_ed.to_str().unwrap(), Some("dev-mac"))
                .expect("add key");
        assert!(inserted);
        assert!(added_key.fingerprint.starts_with("SHA256:"));
        assert_eq!(added_key.comment, "dev-mac");

        // Re-adding the same key updates label in place without duplicating.
        let (_, inserted_again) =
            add_authorized_key_to_file(&auth_keys_path, pub_ed.to_str().unwrap(), Some("dev-mac"))
                .expect("re-add key");
        assert!(!inserted_again);

        let verifier = Arc::new(SshAuthVerifier::new(
            dir.path().to_path_buf(),
            None,
            Vec::new(),
            3600,
            false,
            "local-static-secret".to_string(),
        ));

        // 1. Issue challenge and sign with authorized key.
        let ch = verifier.issue_challenge();
        let sig = sign_challenge_with_ssh_keygen(&ch.challenge, Some(priv_ed.to_str().unwrap()))
            .expect("sign challenge");
        let tok_resp = verifier
            .verify_challenge(SshVerifyRequest {
                challenge_id: ch.challenge_id.clone(),
                signature: sig.clone(),
            })
            .await
            .expect("verify authorized key");
        assert!(tok_resp.token.starts_with(SSH_TOKEN_PREFIX));
        assert_eq!(tok_resp.fingerprint, added_key.fingerprint);
        assert_eq!(tok_resp.label, "dev-mac");

        // 2. Replay of the same challenge must be rejected.
        assert!(
            verifier
                .verify_challenge(SshVerifyRequest {
                    challenge_id: ch.challenge_id,
                    signature: sig,
                })
                .await
                .is_err()
        );

        // 3. Unauthorized key must be rejected.
        let ch2 = verifier.issue_challenge();
        let sig_other =
            sign_challenge_with_ssh_keygen(&ch2.challenge, Some(priv_other.to_str().unwrap()))
                .expect("sign with other key");
        assert!(
            verifier
                .verify_challenge(SshVerifyRequest {
                    challenge_id: ch2.challenge_id,
                    signature: sig_other,
                })
                .await
                .is_err()
        );

        // 4. Non-local access rejects static key and accepts SSH token; local accepts both.
        assert!(
            !verifier
                .authorize_token(Some("local-static-secret"), true)
                .is_ok()
        );
        assert!(
            verifier
                .authorize_token(Some("local-static-secret"), false)
                .is_ok()
        );
        assert!(
            verifier
                .authorize_token(Some(&tok_resp.token), true)
                .is_ok()
        );

        // 5. Removing the key immediately revokes active SSH tokens minted for it.
        let removed =
            remove_authorized_key_from_file(&auth_keys_path, "dev-mac").expect("remove key");
        assert_eq!(removed.len(), 1);
        assert!(
            !verifier
                .authorize_token(Some(&tok_resp.token), true)
                .is_ok()
        );
        assert!(!issued_token_exists_in_db(dir.path(), &tok_resp.token));
        assert_state_db_0600_without_legacy_json(dir.path());
    }

    #[tokio::test]
    async fn persistent_default_ttl_survives_verifier_restart() {
        let dir = tempdir().expect("tempdir");
        let (priv_ed, pub_ed, _) = generate_ed25519_keypair(dir.path(), "id_persistent");
        let auth_keys_path = dir.path().join(AUTHORIZED_KEYS_FILENAME);
        let (added_key, inserted) = add_authorized_key_to_file(
            &auth_keys_path,
            pub_ed.to_str().unwrap(),
            Some("persist-mac"),
        )
        .expect("add key");
        assert!(inserted);
        assert_eq!(DEFAULT_SSH_TOKEN_TTL_SECS, 0);

        let first = Arc::new(SshAuthVerifier::new(
            dir.path().to_path_buf(),
            None,
            Vec::new(),
            DEFAULT_SSH_TOKEN_TTL_SECS,
            false,
            "local-static-secret".to_string(),
        ));
        let ch = first.issue_challenge();
        let sig = sign_challenge_with_ssh_keygen(&ch.challenge, Some(priv_ed.to_str().unwrap()))
            .expect("sign challenge");
        let tok = first
            .verify_challenge(SshVerifyRequest {
                challenge_id: ch.challenge_id,
                signature: sig,
            })
            .await
            .expect("verify authorized key");
        assert_eq!(tok.fingerprint, added_key.fingerprint);
        let now = now_ms();
        assert!(
            tok.expires_at_ms >= now.saturating_add(PERSISTENT_TOKEN_TTL_MS - 60_000),
            "default TTL should mint a far-future expiry: {}",
            tok.expires_at_ms
        );

        assert_state_db_0600_without_legacy_json(dir.path());
        assert!(issued_token_exists_in_db(dir.path(), &tok.token));

        // Simulate a server restart over the same state directory.
        let restarted = Arc::new(SshAuthVerifier::new(
            dir.path().to_path_buf(),
            None,
            Vec::new(),
            DEFAULT_SSH_TOKEN_TTL_SECS,
            false,
            "local-static-secret".to_string(),
        ));
        let decision = restarted.authorize_token(Some(&tok.token), true);
        assert!(
            decision.is_ok(),
            "persisted token should stay valid after restart: {}",
            decision.denial_reason()
        );
    }

    #[tokio::test]
    async fn removing_key_immediately_revokes_persisted_token_and_explicit_ttl_expires() {
        let dir = tempdir().expect("tempdir");
        let (priv_ed, pub_ed, _) = generate_ed25519_keypair(dir.path(), "id_revoke");
        let auth_keys_path = dir.path().join(AUTHORIZED_KEYS_FILENAME);
        add_authorized_key_to_file(
            &auth_keys_path,
            pub_ed.to_str().unwrap(),
            Some("revoke-mac"),
        )
        .expect("add key");

        let verifier = Arc::new(SshAuthVerifier::new(
            dir.path().to_path_buf(),
            None,
            Vec::new(),
            DEFAULT_SSH_TOKEN_TTL_SECS,
            false,
            "local-static-secret".to_string(),
        ));
        let ch = verifier.issue_challenge();
        let sig = sign_challenge_with_ssh_keygen(&ch.challenge, Some(priv_ed.to_str().unwrap()))
            .expect("sign challenge");
        let tok = verifier
            .verify_challenge(SshVerifyRequest {
                challenge_id: ch.challenge_id,
                signature: sig,
            })
            .await
            .expect("verify authorized key");
        assert!(verifier.authorize_token(Some(&tok.token), true).is_ok());

        remove_authorized_key_from_file(&auth_keys_path, "revoke-mac").expect("remove key");
        assert!(
            !verifier.authorize_token(Some(&tok.token), true).is_ok(),
            "removed key should revoke the token on the live verifier"
        );
        assert_state_db_0600_without_legacy_json(dir.path());
        assert!(
            !issued_token_exists_in_db(dir.path(), &tok.token),
            "revoked token should be dropped from state.db"
        );

        let restarted = Arc::new(SshAuthVerifier::new(
            dir.path().to_path_buf(),
            None,
            Vec::new(),
            DEFAULT_SSH_TOKEN_TTL_SECS,
            false,
            "local-static-secret".to_string(),
        ));
        assert!(!restarted.authorize_token(Some(&tok.token), true).is_ok());

        add_authorized_key_to_file(&auth_keys_path, pub_ed.to_str().unwrap(), Some("ttl-mac"))
            .expect("re-add key");
        let ttl_verifier = Arc::new(SshAuthVerifier::new(
            dir.path().to_path_buf(),
            None,
            Vec::new(),
            1,
            false,
            "local-static-secret".to_string(),
        ));
        let ch_ttl = ttl_verifier.issue_challenge();
        let sig_ttl =
            sign_challenge_with_ssh_keygen(&ch_ttl.challenge, Some(priv_ed.to_str().unwrap()))
                .expect("sign challenge");
        let ttl_tok = ttl_verifier
            .verify_challenge(SshVerifyRequest {
                challenge_id: ch_ttl.challenge_id,
                signature: sig_ttl,
            })
            .await
            .expect("verify authorized key with explicit ttl");
        assert!(
            ttl_tok.expires_at_ms <= now_ms().saturating_add(1000 + 5_000),
            "explicit ttl should bound expiry: {}",
            ttl_tok.expires_at_ms
        );
        assert!(
            ttl_verifier
                .authorize_token(Some(&ttl_tok.token), true)
                .is_ok()
        );

        let deadline = ttl_tok.expires_at_ms + 50;
        while now_ms() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            !ttl_verifier
                .authorize_token(Some(&ttl_tok.token), true)
                .is_ok(),
            "explicit positive TTL token should expire"
        );
        assert!(!issued_token_exists_in_db(dir.path(), &ttl_tok.token));
        let ttl_restarted = Arc::new(SshAuthVerifier::new(
            dir.path().to_path_buf(),
            None,
            Vec::new(),
            1,
            false,
            "local-static-secret".to_string(),
        ));
        assert!(
            !ttl_restarted
                .authorize_token(Some(&ttl_tok.token), true)
                .is_ok()
        );
    }

    #[test]
    fn ssh_keygen_available_exact_output_with_normal_and_empty_path() {
        const EMPTY_EXPECTED: &str = "built-in ssh-key verifier ready (external ssh-keygen optional for sk-*/agent client signing)";
        if env::var_os("MOLTEN_TEST_EMPTY_PATH_CHILD").is_some() {
            assert_eq!(
                ssh_keygen_available().expect("empty path ready"),
                EMPTY_EXPECTED
            );
            return;
        }

        let got = ssh_keygen_available().expect("normal path ready");
        let expected = if has_ssh_keygen() {
            let version = Command::new("ssh")
                .arg("-V")
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .output()
                .ok()
                .map(|out| {
                    let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
                    if stderr.is_empty() {
                        String::from_utf8_lossy(&out.stdout).trim().to_string()
                    } else {
                        stderr
                    }
                })
                .filter(|s| !s.is_empty());
            match version {
                Some(ver) => format!("built-in ssh-key verifier ready ({ver})"),
                None => "built-in ssh-key verifier ready (ssh-keygen available)".to_string(),
            }
        } else {
            EMPTY_EXPECTED.to_string()
        };
        assert_eq!(got, expected);

        let exe = env::current_exe().expect("current test binary");
        let child = Command::new(exe)
            .args([
                "--exact",
                "ssh_auth::tests::ssh_keygen_available_exact_output_with_normal_and_empty_path",
                "--nocapture",
            ])
            .env("PATH", "")
            .env("MOLTEN_TEST_EMPTY_PATH_CHILD", "1")
            .output()
            .expect("spawn empty PATH child");
        assert!(
            child.status.success(),
            "empty PATH child failed:\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&child.stdout),
            String::from_utf8_lossy(&child.stderr)
        );
    }

    #[cfg(unix)]
    #[test]
    fn ssh_keygen_available_falls_back_when_ssh_version_unavailable() {
        use std::os::unix::fs::PermissionsExt;

        const EXPECTED: &str = "built-in ssh-key verifier ready (ssh-keygen available)";
        if env::var_os("MOLTEN_TEST_SSH_KEYGEN_ONLY_CHILD").is_some() {
            assert_eq!(
                ssh_keygen_available().expect("ssh-keygen-only path ready"),
                EXPECTED
            );
            return;
        }

        let bin_dir = tempdir().expect("tempdir for stub ssh-keygen");
        let stub = bin_dir.path().join("ssh-keygen");
        fs::write(&stub, b"#!/bin/sh\nexit 0\n").expect("write stub ssh-keygen");
        fs::set_permissions(&stub, fs::Permissions::from_mode(0o755))
            .expect("chmod stub ssh-keygen");

        let exe = env::current_exe().expect("current test binary");
        let child = Command::new(exe)
            .args([
                "--exact",
                "ssh_auth::tests::ssh_keygen_available_falls_back_when_ssh_version_unavailable",
                "--nocapture",
            ])
            .env("PATH", bin_dir.path())
            .env("MOLTEN_TEST_SSH_KEYGEN_ONLY_CHILD", "1")
            .output()
            .expect("spawn ssh-keygen-only PATH child");
        assert!(
            child.status.success(),
            "ssh-keygen-only PATH child failed:\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&child.stdout),
            String::from_utf8_lossy(&child.stderr)
        );
    }

    #[test]
    fn try_sign_private_key_in_memory_handles_plaintext_encrypted_sk_and_missing() {
        let dir = tempdir().expect("tempdir");
        assert!(try_sign_private_key_in_memory("chg", &dir.path().join("missing")).is_none());

        let garbage = dir.path().join("garbage");
        fs::write(&garbage, b"not an openssh key").expect("write garbage");
        assert!(try_sign_private_key_in_memory("chg", &garbage).is_none());

        let (priv_ed, _pub_ed, priv_key) = generate_ed25519_keypair(dir.path(), "id_mem");
        let pub_line = priv_key.public_key().to_openssh().expect("encode pub");
        let authorized = parse_ssh_public_key(&pub_line, "mem").expect("parse pub");
        let sig = try_sign_private_key_in_memory("molten-mem-challenge", &priv_ed)
            .expect("plaintext ed25519 must sign in memory")
            .expect("in-memory signature encoding must succeed");
        let verified = verify_ssh_signature("molten-mem-challenge", &sig, &[authorized])
            .expect("verify in-memory signature");
        assert_eq!(verified.key_type, "ssh-ed25519");

        if has_ssh_keygen() {
            let enc_path = dir.path().join("id_encrypted");
            let status = Command::new("ssh-keygen")
                .args([
                    "-q", "-t", "ed25519", "-N", "testpass", "-C", "enc@test", "-f",
                ])
                .arg(&enc_path)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .expect("spawn ssh-keygen for encrypted key");
            assert!(
                status.success(),
                "ssh-keygen failed to create encrypted key"
            );
            assert!(
                try_sign_private_key_in_memory("molten-enc-challenge", &enc_path).is_none(),
                "encrypted key must not sign in memory"
            );
        }

        // Security-key (sk-ssh-ed25519@openssh.com) private key must return None.
        let push_str = |buf: &mut Vec<u8>, data: &[u8]| {
            buf.extend_from_slice(&(data.len() as u32).to_be_bytes());
            buf.extend_from_slice(data);
        };
        let mut pub_blob = Vec::new();
        push_str(&mut pub_blob, b"sk-ssh-ed25519@openssh.com");
        push_str(&mut pub_blob, &[1u8; 32]);
        push_str(&mut pub_blob, b"ssh:");
        let mut priv_blob = Vec::new();
        priv_blob.extend_from_slice(&42u32.to_be_bytes());
        priv_blob.extend_from_slice(&42u32.to_be_bytes());
        priv_blob.extend_from_slice(&pub_blob);
        priv_blob.push(0); // sk flags
        push_str(&mut priv_blob, &[2u8; 32]); // key handle
        push_str(&mut priv_blob, &[0u8; 0]); // reserved
        push_str(&mut priv_blob, b"sk@test");
        let mut pad = 1u8;
        while priv_blob.len() % 8 != 0 {
            priv_blob.push(pad);
            pad += 1;
        }
        let mut raw = Vec::from(&b"openssh-key-v1\0"[..]);
        push_str(&mut raw, b"none");
        push_str(&mut raw, b"none");
        push_str(&mut raw, b"");
        raw.extend_from_slice(&1u32.to_be_bytes());
        push_str(&mut raw, &pub_blob);
        push_str(&mut raw, &priv_blob);
        let sk_pem = format!(
            "-----BEGIN OPENSSH PRIVATE KEY-----\n{}\n-----END OPENSSH PRIVATE KEY-----\n",
            STANDARD.encode(&raw)
        );
        let sk_path = dir.path().join("id_ed25519_sk");
        fs::write(&sk_path, sk_pem).expect("write sk key");
        assert!(
            try_sign_private_key_in_memory("molten-sk-challenge", &sk_path).is_none(),
            "sk-* key must not sign in memory"
        );
    }

    #[test]
    fn load_issued_tokens_prunes_expired_revoked_and_trims_in_db_order() {
        let dir = tempdir().expect("tempdir");
        let (_priv_ed, pub_ed, _) = generate_ed25519_keypair(dir.path(), "id_trim");
        let auth_keys_path = dir.path().join(AUTHORIZED_KEYS_FILENAME);
        let (authorized, _) =
            add_authorized_key_to_file(&auth_keys_path, pub_ed.to_str().unwrap(), Some("trim"))
                .expect("add key");
        let now = now_ms();
        let expired_tok = format!("{SSH_TOKEN_PREFIX}expired");
        let revoked_tok = format!("{SSH_TOKEN_PREFIX}revoked");
        let earliest_tok = format!("{SSH_TOKEN_PREFIX}earliest");
        let tie_a_tok = format!("{SSH_TOKEN_PREFIX}tie_a");
        let tie_b_tok = format!("{SSH_TOKEN_PREFIX}tie_b");

        let db = StateDb::open(dir.path()).expect("open db");
        db.with_tx(|tx| {
            let mut stmt = tx.prepare(
                "INSERT INTO ssh_issued_tokens
                    (token, fingerprint, label, issued_at_ms, expires_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
            )?;
            stmt.execute(params![
                expired_tok,
                authorized.fingerprint,
                "exp",
                now - 20_000,
                now - 1_000
            ])?;
            stmt.execute(params![
                revoked_tok,
                "SHA256:revoked",
                "rev",
                now,
                now + 500_000
            ])?;
            stmt.execute(params![
                earliest_tok,
                authorized.fingerprint,
                "early",
                now,
                now + 50_000
            ])?;
            stmt.execute(params![
                tie_a_tok,
                authorized.fingerprint,
                "tie-a",
                now,
                now + 100_000
            ])?;
            stmt.execute(params![
                tie_b_tok,
                authorized.fingerprint,
                "tie-b",
                now,
                now + 100_000
            ])?;
            for i in 0..(MAX_ISSUED_TOKENS - 1) {
                let tok = format!("{SSH_TOKEN_PREFIX}keep_{i:05}");
                stmt.execute(params![
                    tok,
                    authorized.fingerprint,
                    "keep",
                    now,
                    now + 200_000 + i as i64
                ])?;
            }
            Ok(())
        })
        .expect("seed issued tokens");

        let verifier = SshAuthVerifier::new(
            dir.path().to_path_buf(),
            None,
            Vec::new(),
            DEFAULT_SSH_TOKEN_TTL_SECS,
            false,
            "local-static-secret".to_string(),
        );
        let mem_tokens: HashSet<String> = verifier
            .state
            .lock()
            .unwrap()
            .tokens
            .keys()
            .cloned()
            .collect();
        let db_tokens: HashSet<String> = db
            .with_conn(|conn| {
                let mut stmt = conn.prepare("SELECT token FROM ssh_issued_tokens")?;
                let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
                rows.collect::<rusqlite::Result<HashSet<_>>>()
            })
            .expect("query db tokens");

        assert_eq!(mem_tokens.len(), MAX_ISSUED_TOKENS);
        assert_eq!(mem_tokens, db_tokens);
        for dropped in [&expired_tok, &revoked_tok, &earliest_tok, &tie_a_tok] {
            assert!(!mem_tokens.contains(dropped), "expected {dropped} pruned");
        }
        assert!(mem_tokens.contains(&tie_b_tok), "tie_b must outrank tie_a");
    }

    #[tokio::test]
    async fn verify_challenge_evicts_same_token_as_db_when_at_capacity() {
        let dir = tempdir().expect("tempdir");
        let (priv_ed, pub_ed, _) = generate_ed25519_keypair(dir.path(), "id_cap");
        let auth_keys_path = dir.path().join(AUTHORIZED_KEYS_FILENAME);
        let (authorized, _) =
            add_authorized_key_to_file(&auth_keys_path, pub_ed.to_str().unwrap(), Some("cap"))
                .expect("add key");
        let now = now_ms();
        let far_expiry = now + 10_000_000;

        let db = StateDb::open(dir.path()).expect("open db");
        db.with_tx(|tx| {
            let mut stmt = tx.prepare(
                "INSERT INTO ssh_issued_tokens
                    (token, fingerprint, label, issued_at_ms, expires_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
            )?;
            for i in 0..MAX_ISSUED_TOKENS {
                let tok = format!("{SSH_TOKEN_PREFIX}existing_{i:05}");
                stmt.execute(params![
                    tok,
                    authorized.fingerprint,
                    "existing",
                    now,
                    far_expiry + i as i64
                ])?;
            }
            Ok(())
        })
        .expect("fill issued token table");

        // Explicit short TTL guarantees the newly minted token expires earlier than every
        // existing row, so DB eviction drops the new token rather than an older row.
        let verifier = Arc::new(SshAuthVerifier::new(
            dir.path().to_path_buf(),
            None,
            Vec::new(),
            60,
            false,
            "local-static-secret".to_string(),
        ));
        let ch = verifier.issue_challenge();
        let sig = try_sign_private_key_in_memory(&ch.challenge, &priv_ed)
            .expect("sign in memory")
            .expect("signature");
        let minted = verifier
            .verify_challenge(SshVerifyRequest {
                challenge_id: ch.challenge_id,
                signature: sig,
            })
            .await
            .expect("verify challenge");
        assert!(minted.expires_at_ms < far_expiry);

        let mem_tokens: HashSet<String> = verifier
            .state
            .lock()
            .unwrap()
            .tokens
            .keys()
            .cloned()
            .collect();
        let db_tokens: HashSet<String> = db
            .with_conn(|conn| {
                let mut stmt = conn.prepare("SELECT token FROM ssh_issued_tokens")?;
                let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
                rows.collect::<rusqlite::Result<HashSet<_>>>()
            })
            .expect("query db tokens");

        assert_eq!(mem_tokens.len(), MAX_ISSUED_TOKENS);
        assert_eq!(mem_tokens, db_tokens);
        assert!(
            !mem_tokens.contains(&minted.token),
            "memory eviction must match DB and drop the earlier-expiring minted token"
        );
    }

    #[test]
    fn cached_token_open_failure_paths_do_not_panic() {
        let dir = tempdir().expect("tempdir");
        let origin = "https://hub.example.com";
        let hint = Some("fail-key");
        let entry = CachedSshTokenEntry {
            token: format!("{SSH_TOKEN_PREFIX}cached_fail"),
            fingerprint: "SHA256:failfp".to_string(),
            label: "fail".to_string(),
            expires_at_ms: now_ms() + 300_000,
        };

        // Regular file occupying state_dir causes StateDb::open to fail in save_cached_token.
        let file_as_dir = dir.path().join("not_a_dir");
        fs::write(&file_as_dir, b"blocker").expect("write blocker file");
        save_cached_token(&file_as_dir, origin, hint, &entry);
        delete_cached_token(&file_as_dir, origin, hint);
        assert!(load_cached_token(&file_as_dir, origin, hint).is_none());
        assert!(file_as_dir.is_file());

        // Existing corrupt state.db passes is_file() and fails StateDb::open in delete_cached_token.
        let corrupt_dir = dir.path().join("corrupt_state");
        fs::create_dir_all(&corrupt_dir).expect("mkdir corrupt_state");
        let corrupt_db = state_db_path(&corrupt_dir);
        fs::write(&corrupt_db, b"not a sqlite database").expect("write corrupt state.db");
        save_cached_token(&corrupt_dir, origin, hint, &entry);
        delete_cached_token(&corrupt_dir, origin, hint);
        assert!(load_cached_token(&corrupt_dir, origin, hint).is_none());
        assert_eq!(
            fs::read(&corrupt_db).expect("read corrupt db"),
            b"not a sqlite database"
        );
    }
}
