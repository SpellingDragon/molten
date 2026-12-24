//! GitHub-style SSH public-key authentication over standard HTTP/HTTPS.
//!
//! Wraps the system `ssh-keygen -Y` process for challenge-response signing and
//! verification (no custom cryptography or SSH tunneling required). Once a
//! client proves possession of a registered SSH private key, the server mints a
//! standard `Bearer` token (`molten_ssh_<hex>`), persisted in the state
//! directory, for subsequent HTTP/HTTPS and standard MCP requests.

use std::collections::{BTreeMap, HashMap, HashSet};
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
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::store::{
    ensure_dir_0700, home_dir, is_loopback_host, now_ms, set_mode_0600, write_bytes_atomic_0600,
};

pub const SSH_AUTH_NAMESPACE: &str = "molten";
pub const SSH_CHALLENGE_PATH: &str = "/v1/auth/ssh/challenge";
pub const SSH_VERIFY_PATH: &str = "/v1/auth/ssh/verify";
pub const SSH_WHOAMI_PATH: &str = "/v1/auth/whoami";
pub const AUTHORIZED_KEYS_FILENAME: &str = "authorized_keys";
pub const SSH_TOKENS_FILENAME: &str = "ssh_tokens.json";
pub const SSH_ISSUED_TOKENS_FILENAME: &str = "ssh_issued_tokens.json";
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

    fn allowed_signer_line(&self) -> String {
        format!("{} {} {}", self.fingerprint, self.key_type, self.key_blob)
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

pub fn ssh_keygen_available() -> Result<String, String> {
    let out = Command::new("ssh")
        .arg("-V")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .map_err(|err| format!("OpenSSH client not found: {err}"))?;
    let version = String::from_utf8_lossy(&out.stderr).trim().to_string();
    let version = if version.is_empty() {
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    } else {
        version
    };
    let keygen_ok = Command::new("ssh-keygen")
        .arg("-?")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok();
    if !keygen_ok {
        return Err("ssh-keygen executable not found in PATH".to_string());
    }
    Ok(if version.is_empty() {
        "ssh-keygen available".to_string()
    } else {
        version
    })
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

pub fn verify_signature_with_ssh_keygen(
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

    let tmp = TempDirGuard::create("molten-ssh-verify")?;
    let signers_path = tmp.path().join("allowed_signers");
    let sig_path = tmp.path().join("challenge.sig");

    let mut signers_buf = String::new();
    for key in authorized_keys {
        signers_buf.push_str(&key.allowed_signer_line());
        signers_buf.push('\n');
    }
    write_temp_file_0600(&signers_path, signers_buf.as_bytes())?;
    write_temp_file_0600(&sig_path, signature.as_bytes())?;

    let find_out = Command::new("ssh-keygen")
        .args(["-Y", "find-principals", "-f"])
        .arg(&signers_path)
        .arg("-s")
        .arg(&sig_path)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .map_err(|err| format!("failed to run ssh-keygen -Y find-principals: {err}"))?;
    if !find_out.status.success() {
        return Err("SSH key is not in authorized_keys".to_string());
    }
    let principal = String::from_utf8_lossy(&find_out.stdout)
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .ok_or_else(|| "SSH key is not in authorized_keys".to_string())?
        .to_string();

    let mut verify_child = Command::new("ssh-keygen")
        .args(["-Y", "verify", "-f"])
        .arg(&signers_path)
        .arg("-I")
        .arg(&principal)
        .args(["-n", SSH_AUTH_NAMESPACE, "-s"])
        .arg(&sig_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|err| format!("failed to run ssh-keygen -Y verify: {err}"))?;
    if let Some(mut stdin) = verify_child.stdin.take() {
        stdin
            .write_all(challenge.as_bytes())
            .map_err(|err| format!("failed to write challenge to ssh-keygen verify: {err}"))?;
    }
    let verify_out = verify_child
        .wait_with_output()
        .map_err(|err| format!("failed waiting for ssh-keygen -Y verify: {err}"))?;
    if !verify_out.status.success() {
        return Err("SSH signature verification failed".to_string());
    }

    authorized_keys
        .iter()
        .find(|k| k.fingerprint == principal)
        .cloned()
        .ok_or_else(|| "verified SSH key no longer authorized".to_string())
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

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct IssuedTokensFile {
    #[serde(default)]
    tokens: BTreeMap<String, SshSessionInfo>,
}

fn issued_tokens_path(state_dir: &Path) -> PathBuf {
    state_dir.join(SSH_ISSUED_TOKENS_FILENAME)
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
    let mut tokens: HashMap<String, SshSessionInfo> =
        fs::read_to_string(issued_tokens_path(state_dir))
            .ok()
            .and_then(|raw| serde_json::from_str::<IssuedTokensFile>(&raw).ok())
            .map(|file| {
                file.tokens
                    .into_iter()
                    .filter(|(_, session)| session.expires_at_ms > now)
                    .filter(|(_, session)| authorized.contains(&session.fingerprint))
                    .collect()
            })
            .unwrap_or_default();
    while tokens.len() > MAX_ISSUED_TOKENS {
        let Some(oldest) = tokens
            .iter()
            .min_by_key(|(_, session)| session.expires_at_ms)
            .map(|(token, _)| token.clone())
        else {
            break;
        };
        tokens.remove(&oldest);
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

    fn persist_issued_tokens(&self, tokens: &HashMap<String, SshSessionInfo>) {
        let file = IssuedTokensFile {
            tokens: tokens
                .iter()
                .map(|(token, session)| (token.clone(), session.clone()))
                .collect(),
        };
        if let Ok(bytes) = serde_json::to_vec_pretty(&file) {
            let _ = write_bytes_atomic_0600(&issued_tokens_path(&self.state_dir), &bytes);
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
            verify_signature_with_ssh_keygen(&challenge, &signature, &keys)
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
        if guard.tokens.len() >= MAX_ISSUED_TOKENS
            && let Some(oldest_tok) = guard
                .tokens
                .iter()
                .min_by_key(|(_, t)| t.expires_at_ms)
                .map(|(k, _)| k.clone())
        {
            guard.tokens.remove(&oldest_tok);
        }
        guard.tokens.insert(token.clone(), info);
        self.persist_issued_tokens(&guard.tokens);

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
                self.persist_issued_tokens(&guard.tokens);
            }
            session
        }?;
        if session.expires_at_ms <= now {
            return None;
        }
        // Revoke immediately if the signing key was removed from authorized_keys.
        let still_authorized = self
            .list_authorized_keys()
            .iter()
            .any(|k| k.fingerprint == session.fingerprint);
        if !still_authorized {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if guard.tokens.remove(token).is_some() {
                self.persist_issued_tokens(&guard.tokens);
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

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SshTokenCacheFile {
    #[serde(default)]
    tokens: BTreeMap<String, CachedSshTokenEntry>,
}

fn token_cache_path(dir: &Path) -> PathBuf {
    dir.join(SSH_TOKENS_FILENAME)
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
    let raw = fs::read_to_string(token_cache_path(dir)).ok()?;
    let file: SshTokenCacheFile = serde_json::from_str(&raw).ok()?;
    let entry = file.tokens.get(&cache_key(origin, ssh_key_hint))?.clone();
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
    let path = token_cache_path(dir);
    let mut file = fs::read_to_string(&path)
        .ok()
        .and_then(|raw| serde_json::from_str::<SshTokenCacheFile>(&raw).ok())
        .unwrap_or_default();
    let now = now_ms();
    file.tokens.retain(|_, v| v.expires_at_ms > now);
    file.tokens
        .insert(cache_key(origin, ssh_key_hint), entry.clone());
    if let Ok(bytes) = serde_json::to_vec_pretty(&file) {
        let _ = write_bytes_atomic_0600(&path, &bytes);
    }
}

fn delete_cached_token(dir: &Path, origin: &str, ssh_key_hint: Option<&str>) {
    let path = token_cache_path(dir);
    let Ok(raw) = fs::read_to_string(&path) else {
        return;
    };
    let Ok(mut file) = serde_json::from_str::<SshTokenCacheFile>(&raw) else {
        return;
    };
    if file
        .tokens
        .remove(&cache_key(origin, ssh_key_hint))
        .is_some()
        && let Ok(bytes) = serde_json::to_vec_pretty(&file)
    {
        let _ = write_bytes_atomic_0600(&path, &bytes);
    }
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
    use tempfile::tempdir;

    fn generate_test_keypair(dir: &Path, name: &str, key_type: &str) -> (PathBuf, PathBuf) {
        let priv_path = dir.join(name);
        let pub_path = dir.join(format!("{name}.pub"));
        let status = Command::new("ssh-keygen")
            .args([
                "-t",
                key_type,
                "-N",
                "",
                "-C",
                &format!("{name}@test"),
                "-f",
            ])
            .arg(&priv_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .expect("spawn ssh-keygen");
        assert!(status.success(), "ssh-keygen failed for {key_type}");
        (priv_path, pub_path)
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

    #[tokio::test]
    async fn ssh_challenge_sign_verify_replay_and_revocation_work_end_to_end() {
        let dir = tempdir().expect("tempdir");
        let (priv_ed, pub_ed) = generate_test_keypair(dir.path(), "id_ed25519", "ed25519");
        let (priv_other, _pub_other) = generate_test_keypair(dir.path(), "id_other", "ed25519");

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
    }

    #[tokio::test]
    async fn persistent_default_ttl_survives_verifier_restart() {
        let dir = tempdir().expect("tempdir");
        let (priv_ed, pub_ed) = generate_test_keypair(dir.path(), "id_persistent", "ed25519");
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

        let persisted_path = dir.path().join(SSH_ISSUED_TOKENS_FILENAME);
        let raw = fs::read_to_string(&persisted_path).expect("persisted issued tokens file");
        assert!(raw.contains(&tok.token));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&persisted_path)
                .expect("metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600, "ssh_issued_tokens.json permission");
        }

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
        let (priv_ed, pub_ed) = generate_test_keypair(dir.path(), "id_revoke", "ed25519");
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
        let persisted_path = dir.path().join(SSH_ISSUED_TOKENS_FILENAME);
        let raw = fs::read_to_string(&persisted_path).expect("persisted issued tokens file");
        assert!(
            !raw.contains(&tok.token),
            "revoked token should be dropped from disk"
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
}
