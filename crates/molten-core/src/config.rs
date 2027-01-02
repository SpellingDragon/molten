use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};

use serde::de::{self, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};

use crate::planes::{
    ExecutionPlaneSpec, PlaneEndpointSpec, is_valid_http_mcp_url, is_valid_plane_id,
    validate_plane_endpoints,
};
use crate::ssh_auth::{DEFAULT_SSH_TOKEN_TTL_SECS, resolve_authorized_keys_path};
use crate::store::is_loopback_host;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum UpstreamKind {
    Acp,
    Dsh,
    ClaudeCode,
    GeminiApi,
    Codex,
}

impl UpstreamKind {
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "dsh" | "deepseek-harness" | "deepseek_harness" | "deepseek" => Self::Dsh,
            "claude-code" | "claude_code" | "claude" => Self::ClaudeCode,
            "qoder" | "qodercli" | "qoder-code" | "qoder_code" => Self::ClaudeCode,
            "gemini-api" | "gemini_api" | "apikey" | "gemini" => Self::GeminiApi,
            "codex" | "openai-codex" | "openai_codex" | "codex-cli" | "codex_cli" => Self::Codex,
            _ => Self::Acp,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Acp => "acp",
            Self::Dsh => "dsh",
            Self::ClaudeCode => "claude-code",
            Self::GeminiApi => "gemini-api",
            Self::Codex => "codex",
        }
    }

    pub fn is_stateful_harness(self) -> bool {
        matches!(self, Self::Acp | Self::Dsh | Self::ClaudeCode | Self::Codex)
    }
}

pub fn is_qoder_upstream_name(raw: &str) -> bool {
    matches!(
        raw.trim().to_ascii_lowercase().as_str(),
        "qoder" | "qodercli" | "qoder-code" | "qoder_code"
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AcpProfile {
    Agy,
    Dsh,
    Generic,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CapabilityOverrides {
    #[serde(alias = "image_direct")]
    pub image_direct: Option<bool>,
    #[serde(alias = "safe_shutdown")]
    pub safe_shutdown: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CapabilityReasons {
    pub image_direct: String,
    pub safe_shutdown: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CapabilityFallback {
    pub image_direct: bool,
    pub safe_shutdown: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CapabilitySnapshot {
    pub image_direct: bool,
    pub safe_shutdown: bool,
    pub probed: bool,
    pub source: String,
    pub timed_out: bool,
    pub fallback: CapabilityFallback,
    pub reasons: CapabilityReasons,
}

impl CapabilitySnapshot {
    pub fn from_overrides(overrides: &[Option<&CapabilityOverrides>]) -> Self {
        let pick = |extract: fn(&CapabilityOverrides) -> Option<bool>, default: bool| {
            for item in overrides.iter().flatten() {
                if let Some(v) = extract(item) {
                    return (v, true);
                }
            }
            (default, false)
        };
        let (img, img_cfg) = pick(|o| o.image_direct, false);
        let (shut, shut_cfg) = pick(|o| o.safe_shutdown, true);
        Self {
            image_direct: img,
            safe_shutdown: shut,
            probed: false,
            source: "default".to_string(),
            timed_out: false,
            fallback: CapabilityFallback {
                image_direct: !img,
                safe_shutdown: !shut,
            },
            reasons: CapabilityReasons {
                image_direct: if img_cfg {
                    "config_override".to_string()
                } else {
                    "default_conservative".to_string()
                },
                safe_shutdown: if shut_cfg {
                    "config_override".to_string()
                } else {
                    "default_conservative".to_string()
                },
            },
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TraceConfigSpec {
    pub enabled: Option<bool>,
    pub dir: Option<String>,
    pub redact: Option<bool>,
    #[serde(alias = "max_entries")]
    pub max_entries: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct AcpDriverConfig {
    pub bin: String,
    pub subcommand: Option<String>,
    pub profile: Option<AcpProfile>,
    #[serde(alias = "extraArgs", alias = "extra_args")]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    pub cwd: Option<String>,
    pub effort: String,
    #[serde(alias = "ephemeral_effort")]
    pub ephemeral_effort: Option<String>,
    #[serde(alias = "ephemeral_model")]
    pub ephemeral_model: Option<String>,
    #[serde(alias = "mcp_only")]
    pub mcp_only: bool,
    #[serde(alias = "max_live_mcp_sessions")]
    pub max_live_mcp_sessions: usize,
    #[serde(alias = "mcp_ready_wait_ms")]
    pub mcp_ready_wait_ms: Option<u64>,
    #[serde(alias = "mcp_ready_retries")]
    pub mcp_ready_retries: usize,
    #[serde(alias = "mcp_notify_timeout_ms")]
    pub mcp_notify_timeout_ms: u64,
    #[serde(alias = "mcp_tool_window_ms")]
    pub mcp_tool_window_ms: Option<u64>,
    #[serde(alias = "interrupt_cancel_ms")]
    pub interrupt_cancel_ms: u64,
    #[serde(alias = "compaction_max_block_reads")]
    pub compaction_max_block_reads: usize,
    #[serde(alias = "sweep_every_minutes")]
    pub sweep_every_minutes: u64,
    #[serde(alias = "archive_after_days")]
    pub archive_after_days: u64,
    #[serde(alias = "spill_retention_hours")]
    pub spill_retention_hours: Option<u64>,
    #[serde(alias = "spill_max_files")]
    pub spill_max_files: Option<usize>,
    #[serde(alias = "spill_max_bytes")]
    pub spill_max_bytes: Option<u64>,
    #[serde(alias = "context_orphan_hours")]
    pub context_orphan_hours: Option<u64>,
    #[serde(alias = "context_max_dirs")]
    pub context_max_dirs: Option<usize>,
    #[serde(alias = "context_max_bytes")]
    pub context_max_bytes: Option<u64>,
    #[serde(alias = "tmp_retention_minutes")]
    pub tmp_retention_minutes: Option<u64>,
    #[serde(alias = "task_retention_days")]
    pub task_retention_days: Option<u64>,
    #[serde(alias = "task_max_entries")]
    pub task_max_entries: Option<usize>,
    #[serde(alias = "mcp_log_max_bytes")]
    pub mcp_log_max_bytes: u64,
    #[serde(alias = "mcp_log_keep")]
    pub mcp_log_keep: usize,
    #[serde(alias = "probe_on_start")]
    pub probe_on_start: bool,
    #[serde(alias = "probe_timeout_ms")]
    pub probe_timeout_ms: Option<u64>,
    #[serde(alias = "probe_image_timeout_ms")]
    pub probe_image_timeout_ms: Option<u64>,
    pub capabilities: Option<CapabilityOverrides>,
    pub trace: Option<TraceConfigSpec>,
    #[serde(alias = "trace_dir")]
    pub trace_dir: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "default_planes"
    )]
    pub default_planes: Option<Vec<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "allowed_planes"
    )]
    pub allowed_planes: Option<Vec<String>>,
}

impl Default for AcpDriverConfig {
    fn default() -> Self {
        Self {
            bin: "agy".to_string(),
            subcommand: None,
            profile: None,
            args: vec!["--dangerously-skip-permissions".to_string()],
            env: BTreeMap::new(),
            cwd: None,
            effort: "high".to_string(),
            ephemeral_effort: None,
            ephemeral_model: None,
            mcp_only: true,
            max_live_mcp_sessions: 16,
            mcp_ready_wait_ms: None,
            mcp_ready_retries: 1,
            mcp_notify_timeout_ms: 5_000,
            mcp_tool_window_ms: None,
            interrupt_cancel_ms: 1_500,
            compaction_max_block_reads: 8,
            sweep_every_minutes: 60,
            archive_after_days: 30,
            spill_retention_hours: Some(24),
            spill_max_files: Some(500),
            spill_max_bytes: Some(64 * 1024 * 1024),
            context_orphan_hours: Some(1),
            context_max_dirs: Some(200),
            context_max_bytes: Some(64 * 1024 * 1024),
            tmp_retention_minutes: Some(60),
            task_retention_days: Some(7),
            task_max_entries: Some(500),
            mcp_log_max_bytes: 5 * 1024 * 1024,
            mcp_log_keep: 3,
            probe_on_start: false,
            probe_timeout_ms: None,
            probe_image_timeout_ms: None,
            capabilities: None,
            trace: None,
            trace_dir: None,
            default_planes: None,
            allowed_planes: None,
        }
    }
}

impl AcpDriverConfig {
    pub fn resolved_profile(&self, upstream_raw: &str) -> AcpProfile {
        if let Some(p) = self.profile {
            return p;
        }
        let bin_name = Path::new(&self.bin)
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or(&self.bin)
            .to_ascii_lowercase();
        let up = upstream_raw.trim().to_ascii_lowercase();
        if matches!(
            up.as_str(),
            "dsh" | "deepseek-harness" | "deepseek_harness" | "deepseek"
        ) || bin_name == "dsh"
        {
            AcpProfile::Dsh
        } else if up == "agy" || bin_name.contains("agy") {
            AcpProfile::Agy
        } else {
            AcpProfile::Generic
        }
    }

    pub fn resolved_subcommand(&self, upstream_raw: &str) -> Option<&str> {
        if let Some(sub) = self.subcommand.as_deref() {
            return if sub.is_empty() { None } else { Some(sub) };
        }
        if self.resolved_profile(upstream_raw) == AcpProfile::Agy {
            Some("acp")
        } else {
            None
        }
    }

    pub fn effective_mcp_ready_wait_ms(&self) -> u64 {
        self.mcp_ready_wait_ms
            .unwrap_or(if self.mcp_only { 3_000 } else { 0 })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct DshDriverConfig {
    pub enabled: bool,
    pub bin: String,
    #[serde(alias = "entry_script", alias = "script")]
    pub entry_script: Option<String>,
    #[serde(alias = "dsh_profile")]
    pub dsh_profile: String,
    #[serde(alias = "extraArgs", alias = "extra_args")]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    pub cwd: Option<String>,
    pub home: Option<String>,
    pub effort: String,
    #[serde(alias = "ephemeral_effort")]
    pub ephemeral_effort: Option<String>,
    #[serde(alias = "ephemeral_model")]
    pub ephemeral_model: Option<String>,
    pub provider: String,
    #[serde(alias = "default_model")]
    pub default_model: String,
    pub models: Vec<String>,
    #[serde(alias = "exclude_providers")]
    pub exclude_providers: Vec<String>,
    #[serde(alias = "mcp_only")]
    pub mcp_only: bool,
    #[serde(alias = "mcp_ready_wait_ms")]
    pub mcp_ready_wait_ms: Option<u64>,
    #[serde(alias = "mcp_ready_retries")]
    pub mcp_ready_retries: usize,
    #[serde(alias = "probe_on_start")]
    pub probe_on_start: bool,
    pub capabilities: Option<CapabilityOverrides>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "default_planes"
    )]
    pub default_planes: Option<Vec<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "allowed_planes"
    )]
    pub allowed_planes: Option<Vec<String>>,
}

impl Default for DshDriverConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            bin: "dsh".to_string(),
            entry_script: None,
            dsh_profile: "acp".to_string(),
            args: Vec::new(),
            env: BTreeMap::new(),
            cwd: None,
            home: None,
            effort: "high".to_string(),
            ephemeral_effort: None,
            ephemeral_model: None,
            provider: "deepseek-official".to_string(),
            default_model: "deepseek-flash".to_string(),
            models: vec!["deepseek-flash".to_string(), "deepseek-v4-pro".to_string()],
            exclude_providers: vec!["magpie".to_string()],
            mcp_only: true,
            mcp_ready_wait_ms: None,
            mcp_ready_retries: 1,
            probe_on_start: false,
            capabilities: None,
            default_planes: None,
            allowed_planes: None,
        }
    }
}

impl DshDriverConfig {
    pub fn effective_mcp_ready_wait_ms(&self) -> u64 {
        self.mcp_ready_wait_ms
            .unwrap_or(if self.mcp_only { 3_000 } else { 0 })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct ClaudeDriverConfig {
    pub bin: String,
    pub args: Vec<String>,
    pub cwd: Option<String>,
    pub effort: String,
    #[serde(alias = "ephemeral_model")]
    pub ephemeral_model: Option<String>,
    #[serde(alias = "strict_mcp")]
    pub strict_mcp: bool,
    #[serde(alias = "disable_native_tools")]
    pub disable_native_tools: bool,
    #[serde(alias = "permission_mode")]
    pub permission_mode: String,
    pub models: Vec<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "default_planes"
    )]
    pub default_planes: Option<Vec<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "allowed_planes"
    )]
    pub allowed_planes: Option<Vec<String>>,
}

pub type ClaudeCodeConfig = ClaudeDriverConfig;

impl Default for ClaudeDriverConfig {
    fn default() -> Self {
        Self {
            bin: "claude".to_string(),
            args: Vec::new(),
            cwd: None,
            effort: "high".to_string(),
            ephemeral_model: Some("claude-haiku-4-5".to_string()),
            strict_mcp: true,
            disable_native_tools: true,
            permission_mode: "bypassPermissions".to_string(),
            models: vec![
                "claude-sonnet-4-6".to_string(),
                "claude-opus-4-7".to_string(),
                "claude-haiku-4-5".to_string(),
            ],
            default_planes: None,
            allowed_planes: None,
        }
    }
}

impl ClaudeDriverConfig {
    pub fn qoder_default() -> Self {
        Self {
            bin: "qodercli".to_string(),
            args: Vec::new(),
            cwd: None,
            effort: "high".to_string(),
            ephemeral_model: Some("efficient".to_string()),
            strict_mcp: true,
            disable_native_tools: true,
            permission_mode: "bypassPermissions".to_string(),
            models: vec![
                "ultimate".to_string(),
                "auto".to_string(),
                "efficient".to_string(),
            ],
            default_planes: None,
            allowed_planes: None,
        }
    }

    pub fn is_qoder_profile(&self, upstream_raw: &str) -> bool {
        if is_qoder_upstream_name(upstream_raw) {
            return true;
        }
        let bin_name = Path::new(&self.bin)
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or(&self.bin)
            .to_ascii_lowercase();
        matches!(bin_name.as_str(), "qoder" | "qodercli" | "qoder.exe")
            || self.bin.to_ascii_lowercase().contains("qoder.app")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct CodexDriverConfig {
    pub bin: String,
    pub args: Vec<String>,
    pub cwd: Option<String>,
    pub env: BTreeMap<String, String>,
    #[serde(alias = "codex_home")]
    pub codex_home: Option<String>,
    pub effort: String,
    #[serde(alias = "strict_mcp")]
    pub strict_mcp: bool,
    #[serde(alias = "disable_native_tools")]
    pub disable_native_tools: bool,
    #[serde(alias = "mcp_tool_timeout_sec")]
    pub mcp_tool_timeout_sec: u64,
    pub models: Vec<String>,
    pub capabilities: Option<CapabilityOverrides>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "default_planes"
    )]
    pub default_planes: Option<Vec<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "allowed_planes"
    )]
    pub allowed_planes: Option<Vec<String>>,
}

impl Default for CodexDriverConfig {
    fn default() -> Self {
        Self {
            bin: "codex".to_string(),
            args: Vec::new(),
            cwd: None,
            env: BTreeMap::new(),
            codex_home: None,
            effort: "medium".to_string(),
            strict_mcp: true,
            disable_native_tools: true,
            mcp_tool_timeout_sec: 3600,
            models: vec![
                "gpt-6.3-astra".to_string(),
                "gpt-6.2-astra".to_string(),
                "gpt-6.2-sol".to_string(),
                "gpt-6.1-terra".to_string(),
                "gpt-6.1-sol".to_string(),
                "gpt-6-astra".to_string(),
                "gpt-6-sol".to_string(),
                "gpt-6-luna".to_string(),
            ],
            capabilities: None,
            default_planes: None,
            allowed_planes: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct GeminiApiConfig {
    #[serde(alias = "api_base")]
    pub api_base: String,
    #[serde(alias = "api_key_env")]
    pub api_key_env: String,
    #[serde(alias = "timeout_ms")]
    pub timeout_ms: u64,
}

impl Default for GeminiApiConfig {
    fn default() -> Self {
        Self {
            api_base: "https://generativelanguage.googleapis.com/v1beta".to_string(),
            api_key_env: "GEMINI_API_KEY".to_string(),
            timeout_ms: 300_000,
        }
    }
}

fn default_ssh_token_ttl_secs() -> u64 {
    DEFAULT_SSH_TOKEN_TTL_SECS
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct AuthConfig {
    #[serde(alias = "require_ssh_auth")]
    pub require_ssh_auth: bool,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "authorized_keys_file"
    )]
    pub authorized_keys_file: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        alias = "authorized_keys"
    )]
    pub authorized_keys: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "ssh_key")]
    pub ssh_key: Option<String>,
    #[serde(default = "default_ssh_token_ttl_secs", alias = "token_ttl_secs")]
    pub token_ttl_secs: u64,
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            require_ssh_auth: false,
            authorized_keys_file: None,
            authorized_keys: Vec::new(),
            ssh_key: None,
            token_ttl_secs: DEFAULT_SSH_TOKEN_TTL_SECS,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct FeaturesConfig {
    #[serde(alias = "multi_plane")]
    pub multi_plane: bool,
    #[serde(alias = "syscall_interceptors")]
    pub syscall_interceptors: bool,
    #[serde(alias = "vault_redaction")]
    pub vault_redaction: bool,
    #[serde(alias = "distributed_fabric")]
    pub distributed_fabric: bool,
}

impl Default for FeaturesConfig {
    fn default() -> Self {
        Self {
            multi_plane: true,
            syscall_interceptors: true,
            vault_redaction: true,
            distributed_fabric: true,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReasoningSlotMode {
    #[default]
    #[serde(rename = "local", alias = "LOCAL")]
    Local,
    #[serde(rename = "remote-peer", alias = "remote_peer", alias = "remotePeer")]
    RemotePeer,
    #[serde(
        rename = "registered-peer",
        alias = "registered_peer",
        alias = "registeredPeer"
    )]
    RegisteredPeer,
}

impl ReasoningSlotMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::RemotePeer => "remote-peer",
            Self::RegisteredPeer => "registered-peer",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct ReasoningSlotSpec {
    pub id: String,
    pub mode: ReasoningSlotMode,
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none", alias = "peer_url")]
    pub peer_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", alias = "peer_key")]
    pub peer_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", alias = "peer_key_env")]
    pub peer_key_env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "ssh_key")]
    pub ssh_key: Option<String>,
    pub models: Vec<String>,
    #[serde(alias = "fallback_slots")]
    pub fallback_slots: Vec<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "default_planes"
    )]
    pub default_planes: Option<Vec<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "allowed_planes"
    )]
    pub allowed_planes: Option<Vec<String>>,
}

impl Default for ReasoningSlotSpec {
    fn default() -> Self {
        Self {
            id: String::new(),
            mode: ReasoningSlotMode::Local,
            kind: "acp".to_string(),
            peer_url: None,
            peer_key: None,
            peer_key_env: None,
            ssh_key: None,
            models: Vec::new(),
            fallback_slots: Vec::new(),
            default_planes: None,
            allowed_planes: None,
        }
    }
}

impl ReasoningSlotSpec {
    pub fn upstream_kind(&self) -> UpstreamKind {
        UpstreamKind::parse(&self.kind)
    }

    pub fn resolve_peer_key(&self, fallback_gateway_key: &str) -> String {
        if let Some(key) = self
            .peer_key
            .as_deref()
            .map(str::trim)
            .filter(|key| !key.is_empty())
        {
            return key.to_string();
        }
        if let Some(env_key) = self
            .peer_key_env
            .as_deref()
            .map(str::trim)
            .filter(|key| !key.is_empty())
            && let Ok(value) = env::var(env_key)
        {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
        fallback_gateway_key.trim().to_string()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct MoltenConfig {
    pub host: String,
    pub port: u16,
    pub key: String,
    #[serde(alias = "min_interval_ms")]
    pub min_interval_ms: u64,
    #[serde(alias = "jitter_ms")]
    pub jitter_ms: u64,
    #[serde(alias = "queue_timeout_ms")]
    pub queue_timeout_ms: u64,
    #[serde(alias = "abort_wait_ms")]
    pub abort_wait_ms: u64,
    #[serde(alias = "shutdown_drain_ms")]
    pub shutdown_drain_ms: u64,
    #[serde(alias = "max_inbound_bytes")]
    pub max_inbound_bytes: usize,
    #[serde(alias = "max_body_bytes")]
    pub max_body_bytes: usize,
    #[serde(alias = "max_contents")]
    pub max_contents: usize,
    #[serde(alias = "max_latest_images")]
    pub max_latest_images: usize,
    #[serde(alias = "max_image_bytes")]
    pub max_image_bytes: usize,
    #[serde(alias = "max_turn_media_bytes")]
    pub max_turn_media_bytes: usize,
    #[serde(alias = "driver")]
    pub upstream: String,
    #[serde(alias = "agy")]
    pub acp: AcpDriverConfig,
    #[serde(alias = "deepseek_harness")]
    pub dsh: DshDriverConfig,
    #[serde(alias = "claude_code")]
    pub claude: ClaudeDriverConfig,
    #[serde(default = "ClaudeDriverConfig::qoder_default")]
    pub qoder: ClaudeDriverConfig,
    #[serde(alias = "gemini_api")]
    pub gemini_api: GeminiApiConfig,
    #[serde(alias = "codex_cli")]
    pub codex: CodexDriverConfig,
    pub capabilities: Option<CapabilityOverrides>,
    #[serde(default)]
    pub auth: AuthConfig,
    pub features: FeaturesConfig,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "default_plane"
    )]
    pub default_plane: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "BTreeMap::is_empty",
        alias = "workspace_planes"
    )]
    pub workspace_planes: BTreeMap<String, String>,
    #[serde(
        alias = "execution_planes",
        deserialize_with = "deserialize_execution_planes"
    )]
    pub execution_planes: Vec<ExecutionPlaneSpec>,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        alias = "plane_endpoints"
    )]
    pub plane_endpoints: Vec<PlaneEndpointSpec>,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        alias = "reasoning_slots"
    )]
    pub reasoning_slots: Vec<ReasoningSlotSpec>,
}

impl Default for MoltenConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 8318,
            key: "CHANGE_ME".to_string(),
            min_interval_ms: 500,
            jitter_ms: 250,
            queue_timeout_ms: 30_000,
            abort_wait_ms: 10_000,
            shutdown_drain_ms: 10_000,
            max_inbound_bytes: 256 * 1024 * 1024,
            max_body_bytes: 4 * 1024 * 1024,
            max_contents: 200,
            max_latest_images: 4,
            max_image_bytes: 8 * 1024 * 1024,
            max_turn_media_bytes: 12 * 1024 * 1024,
            upstream: "acp".to_string(),
            acp: AcpDriverConfig::default(),
            dsh: DshDriverConfig::default(),
            claude: ClaudeDriverConfig::default(),
            qoder: ClaudeDriverConfig::qoder_default(),
            gemini_api: GeminiApiConfig::default(),
            codex: CodexDriverConfig::default(),
            capabilities: None,
            auth: AuthConfig::default(),
            features: FeaturesConfig::default(),
            default_plane: None,
            workspace_planes: BTreeMap::new(),
            execution_planes: Vec::new(),
            plane_endpoints: Vec::new(),
            reasoning_slots: Vec::new(),
        }
    }
}

impl MoltenConfig {
    pub fn upstream_kind(&self) -> UpstreamKind {
        UpstreamKind::parse(&self.upstream)
    }

    pub fn is_qoder_upstream(&self) -> bool {
        self.effective_stream_cli_config(&self.upstream)
            .is_qoder_profile(&self.upstream)
    }

    pub fn effective_stream_cli_config(&self, upstream_raw: &str) -> &ClaudeDriverConfig {
        if is_qoder_upstream_name(upstream_raw) {
            &self.qoder
        } else {
            &self.claude
        }
    }

    pub fn has_dsh_secondary(&self) -> bool {
        self.dsh.enabled && self.upstream_kind() != UpstreamKind::Dsh
    }

    pub fn default_capabilities(&self) -> CapabilitySnapshot {
        CapabilitySnapshot::from_overrides(&[
            self.acp.capabilities.as_ref(),
            self.capabilities.as_ref(),
        ])
    }

    pub fn normalized_default_plane(&self) -> Option<String> {
        self.default_plane
            .as_deref()
            .map(str::trim)
            .filter(|plane| !plane.is_empty())
            .map(str::to_string)
    }

    pub fn normalized_workspace_planes(&self) -> BTreeMap<String, String> {
        self.workspace_planes
            .iter()
            .map(|(path, plane)| {
                (
                    normalize_workspace_plane_key(path),
                    plane.trim().to_string(),
                )
            })
            .collect()
    }

    pub fn dsh_capabilities(&self) -> CapabilitySnapshot {
        CapabilitySnapshot::from_overrides(&[
            self.dsh.capabilities.as_ref(),
            self.capabilities.as_ref(),
        ])
    }

    pub fn codex_capabilities(&self) -> CapabilitySnapshot {
        CapabilitySnapshot::from_overrides(&[
            self.codex.capabilities.as_ref(),
            self.capabilities.as_ref(),
        ])
    }

    pub fn validate(&self) -> Result<Vec<String>, String> {
        self.validate_with_state_dir(None)
    }

    pub fn validate_with_state_dir(&self, state_dir: Option<&Path>) -> Result<Vec<String>, String> {
        let key = self.key.trim();
        let has_configured_ssh_keys = !self.auth.authorized_keys.is_empty()
            || self
                .auth
                .authorized_keys_file
                .as_deref()
                .is_some_and(|p| !p.trim().is_empty());
        let has_disk_ssh_keys = match state_dir {
            Some(base_dir)
                if !has_configured_ssh_keys && (key.is_empty() || key == "CHANGE_ME") =>
            {
                let authorized_keys_path = resolve_authorized_keys_path(base_dir, None);
                fs::read_to_string(authorized_keys_path).is_ok_and(|contents| {
                    contents.lines().any(|line| {
                        let trimmed = line.trim();
                        !trimmed.is_empty() && !trimmed.starts_with('#')
                    })
                })
            }
            _ => false,
        };
        let has_ssh_keys = has_configured_ssh_keys || has_disk_ssh_keys;
        if key.is_empty() && !has_ssh_keys {
            return Err("invalid config: key must be a non-empty string".to_string());
        }
        if key == "CHANGE_ME" {
            if !is_loopback_host(Some(&self.host)) && !has_ssh_keys {
                return Err(format!(
                    "refusing default CHANGE_ME key on non-loopback host \"{}\"",
                    self.host
                ));
            }
            if is_loopback_host(Some(&self.host)) {
                return Ok(vec![
                    "using default CHANGE_ME key on loopback host".to_string(),
                ]);
            }
        }
        Ok(Vec::new())
    }

    pub fn parse_str(raw: &str, ext_hint: Option<&str>) -> Result<Self, String> {
        let trimmed = raw.trim_start();
        let prefer_json =
            ext_hint.is_some_and(|e| e.eq_ignore_ascii_case("json")) || trimmed.starts_with('{');
        let parsed = if prefer_json {
            match serde_json::from_str::<Self>(raw) {
                Ok(cfg) => cfg,
                Err(primary_err) => toml::from_str::<Self>(raw)
                    .map_err(|_| format!("failed to parse JSON config: {primary_err}"))?,
            }
        } else {
            match toml::from_str::<Self>(raw) {
                Ok(cfg) => cfg,
                Err(primary_err) => serde_json::from_str::<Self>(raw)
                    .map_err(|_| format!("failed to parse TOML config: {primary_err}"))?,
            }
        };
        parsed.validate_plane_ids()?;
        parsed.validate_plane_routing()?;
        parsed.validate_fabric_specs()?;
        Ok(parsed)
    }

    pub fn load_from_path(path: &Path) -> Result<Self, String> {
        let raw = fs::read_to_string(path)
            .map_err(|e| format!("cannot read config {}: {e}", path.display()))?;
        let ext = path.extension().and_then(|s| s.to_str());
        let mut cfg = Self::parse_str(&raw, ext)?;
        cfg.apply_env_overrides();
        Ok(cfg)
    }

    pub fn apply_env_overrides(&mut self) {
        apply_env_flag("MOLTEN_FEATURE_MULTI_PLANE", &mut self.features.multi_plane);
        apply_env_flag(
            "MOLTEN_FEATURE_SYSCALL_INTERCEPTORS",
            &mut self.features.syscall_interceptors,
        );
        apply_env_flag(
            "MOLTEN_FEATURE_VAULT_REDACTION",
            &mut self.features.vault_redaction,
        );
        apply_env_flag(
            "MOLTEN_FEATURE_DISTRIBUTED_FABRIC",
            &mut self.features.distributed_fabric,
        );
        apply_env_flag("MOLTEN_REQUIRE_SSH_AUTH", &mut self.auth.require_ssh_auth);
        if let Ok(v) = env::var("MOLTEN_SSH_KEY")
            && !v.trim().is_empty()
        {
            self.auth.ssh_key = Some(v.trim().to_string());
        }
        if let Ok(v) = env::var("MOLTEN_AUTHORIZED_KEYS")
            && !v.trim().is_empty()
        {
            self.auth.authorized_keys_file = Some(v.trim().to_string());
        }
    }

    fn validate_plane_ids(&self) -> Result<(), String> {
        for (idx, plane) in self.execution_planes.iter().enumerate() {
            check_plane_id(&format!("execution_planes[{idx}]"), &plane.id)?;
        }
        for (backend, default_planes, allowed_planes) in [
            ("acp", &self.acp.default_planes, &self.acp.allowed_planes),
            ("dsh", &self.dsh.default_planes, &self.dsh.allowed_planes),
            (
                "claude",
                &self.claude.default_planes,
                &self.claude.allowed_planes,
            ),
            (
                "qoder",
                &self.qoder.default_planes,
                &self.qoder.allowed_planes,
            ),
            (
                "codex",
                &self.codex.default_planes,
                &self.codex.allowed_planes,
            ),
        ] {
            for (idx, id) in default_planes.iter().flatten().enumerate() {
                check_plane_id(&format!("{backend}.default_planes[{idx}]"), id)?;
            }
            for (idx, id) in allowed_planes.iter().flatten().enumerate() {
                check_plane_id(&format!("{backend}.allowed_planes[{idx}]"), id)?;
            }
        }
        Ok(())
    }

    fn validate_plane_routing(&self) -> Result<(), String> {
        let declared_planes: BTreeSet<&str> = self
            .execution_planes
            .iter()
            .map(|plane| plane.id.trim())
            .collect();
        let check_declared = !declared_planes.is_empty();
        if let Some(raw) = self.default_plane.as_deref() {
            let plane = raw.trim();
            if plane.is_empty() {
                return Err("invalid config: default_plane must not be empty".to_string());
            }
            check_plane_id("default_plane", plane)?;
            if check_declared && plane != "local" && !declared_planes.contains(plane) {
                return Err(format!(
                    "invalid config: default_plane references undeclared execution plane \"{plane}\""
                ));
            }
        }
        for (raw_path, raw_plane) in &self.workspace_planes {
            let path = raw_path.trim();
            if path.is_empty() || raw_path.chars().any(char::is_control) {
                return Err(
                    "invalid config: workspace_planes key must be a non-empty path".to_string(),
                );
            }
            let plane = raw_plane.trim();
            check_plane_id(&format!("workspace_planes[\"{path}\"]"), plane)?;
            if check_declared && plane != "local" && !declared_planes.contains(plane) {
                return Err(format!(
                    "invalid config: workspace_planes[\"{path}\"] references undeclared execution plane \"{plane}\""
                ));
            }
        }
        Ok(())
    }

    fn validate_fabric_specs(&self) -> Result<(), String> {
        if !self.plane_endpoints.is_empty() {
            validate_plane_endpoints(self.plane_endpoints.clone())
                .map_err(|err| format!("invalid config: {err}"))?;
            if !self.execution_planes.is_empty() {
                let declared_planes: BTreeSet<&str> = self
                    .execution_planes
                    .iter()
                    .map(|plane| plane.id.trim())
                    .collect();
                for (idx, ep) in self.plane_endpoints.iter().enumerate() {
                    if !declared_planes.contains(ep.plane_id.trim()) {
                        return Err(format!(
                            "invalid config: plane_endpoints[{idx}] references undeclared execution plane \"{}\"",
                            ep.plane_id.trim()
                        ));
                    }
                }
            }
        }
        let mut seen = BTreeSet::new();
        for (idx, slot) in self.reasoning_slots.iter().enumerate() {
            let id = slot.id.trim();
            if !is_valid_plane_id(id) {
                return Err(format!(
                    "invalid config: reasoning_slots[{idx}].id \"{id}\" must match ^[a-z0-9][a-z0-9_-]{{0,31}}$"
                ));
            }
            if !seen.insert(id) {
                return Err(format!(
                    "invalid config: duplicate reasoning slot id \"{id}\""
                ));
            }
            if slot.mode == ReasoningSlotMode::RemotePeer
                && !slot.peer_url.as_deref().is_some_and(is_valid_http_mcp_url)
            {
                return Err(format!(
                    "invalid config: reasoning_slots[{idx}].peer_url must be a valid http(s) URL"
                ));
            }
            for (fidx, target) in slot.fallback_slots.iter().enumerate() {
                let target = target.trim();
                if !is_valid_plane_id(target) {
                    return Err(format!(
                        "invalid config: reasoning_slots[{idx}].fallback_slots[{fidx}] plane id \"{target}\" must match ^[a-z0-9][a-z0-9_-]{{0,31}}$"
                    ));
                }
                if target == id {
                    return Err(format!(
                        "invalid config: reasoning_slots[{idx}].fallback_slots[{fidx}] must not reference its own slot id \"{id}\""
                    ));
                }
            }
            for (pidx, plane_id) in slot.default_planes.iter().flatten().enumerate() {
                check_plane_id(
                    &format!("reasoning_slots[{idx}].default_planes[{pidx}]"),
                    plane_id,
                )?;
            }
            for (pidx, plane_id) in slot.allowed_planes.iter().flatten().enumerate() {
                check_plane_id(
                    &format!("reasoning_slots[{idx}].allowed_planes[{pidx}]"),
                    plane_id,
                )?;
            }
        }
        for (idx, slot) in self.reasoning_slots.iter().enumerate() {
            for (fidx, target) in slot.fallback_slots.iter().enumerate() {
                let target = target.trim();
                if !seen.contains(target) {
                    return Err(format!(
                        "invalid config: reasoning_slots[{idx}].fallback_slots[{fidx}] references unknown reasoning slot \"{target}\""
                    ));
                }
            }
        }
        Ok(())
    }

    pub fn resolve_config_path(dir: &Path, explicit: Option<&Path>) -> PathBuf {
        if let Some(p) = explicit {
            return p.to_path_buf();
        }
        for env_key in ["MOLTEN_CONFIG", "BRIDGE_CONFIG"] {
            if let Ok(v) = env::var(env_key)
                && !v.trim().is_empty()
            {
                return PathBuf::from(v.trim());
            }
        }
        let toml_path = dir.join("config.toml");
        if toml_path.exists() {
            return toml_path;
        }
        let json_path = dir.join("config.json");
        if json_path.exists() {
            return json_path;
        }
        toml_path
    }

    pub fn load_in_dir(dir: &Path, explicit: Option<&Path>) -> Result<(Self, PathBuf), String> {
        let path = Self::resolve_config_path(dir, explicit);
        let cfg = Self::load_from_path(&path)?;
        Ok((cfg, path))
    }
}

fn deserialize_execution_planes<'de, D>(
    deserializer: D,
) -> Result<Vec<ExecutionPlaneSpec>, D::Error>
where
    D: Deserializer<'de>,
{
    struct ExecutionPlanesVisitor;

    impl<'de> Visitor<'de> for ExecutionPlanesVisitor {
        type Value = Vec<ExecutionPlaneSpec>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str(
                "an array of execution plane specs or a map from plane id to execution plane spec",
            )
        }

        fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
        where
            A: SeqAccess<'de>,
        {
            let mut planes = Vec::new();
            while let Some(plane) = seq.next_element::<ExecutionPlaneSpec>()? {
                planes.push(plane);
            }
            Ok(planes)
        }

        fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
        where
            A: MapAccess<'de>,
        {
            let mut planes = Vec::new();
            while let Some((key, mut fields)) = map.next_entry::<String, Map<String, Value>>()? {
                if !is_valid_plane_id(&key) {
                    return Err(de::Error::custom(format!(
                        "invalid config: execution_planes plane id \"{key}\" must match ^[a-z0-9][a-z0-9_-]{{0,31}}$"
                    )));
                }
                match fields.get("id") {
                    None => {
                        fields.insert("id".to_string(), Value::String(key.clone()));
                    }
                    Some(Value::String(id)) if id == &key => {}
                    Some(Value::String(id)) => {
                        return Err(de::Error::custom(format!(
                            "invalid config: execution_planes map key \"{key}\" conflicts with inner id \"{id}\"; omit id or make it match the key"
                        )));
                    }
                    Some(_) => {
                        return Err(de::Error::custom(format!(
                            "invalid config: execution_planes.{key}.id must be a string"
                        )));
                    }
                }
                let plane = serde_json::from_value::<ExecutionPlaneSpec>(Value::Object(fields))
                    .map_err(de::Error::custom)?;
                planes.push(plane);
            }
            Ok(planes)
        }
    }

    deserializer.deserialize_any(ExecutionPlanesVisitor)
}

fn apply_env_flag(key: &str, slot: &mut bool) {
    let Ok(raw) = env::var(key) else {
        return;
    };
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => *slot = true,
        "0" | "false" | "no" | "off" => *slot = false,
        _ => {}
    }
}

fn check_plane_id(field: &str, id: &str) -> Result<(), String> {
    if is_valid_plane_id(id) {
        return Ok(());
    }
    Err(format!(
        "invalid config: {field} plane id \"{id}\" must match ^[a-z0-9][a-z0-9_-]{{0,31}}$"
    ))
}

fn normalize_workspace_plane_key(raw: &str) -> String {
    let unified = raw.trim().replace('\\', "/");
    let mut normalized = String::with_capacity(unified.len());
    for ch in unified.chars() {
        if ch == '/' && normalized.ends_with('/') {
            continue;
        }
        normalized.push(ch);
    }
    while normalized.len() > 1 && normalized.ends_with('/') {
        normalized.pop();
    }
    normalized
}

#[cfg(test)]
mod wo_01_2_tests {
    use super::*;

    #[test]
    fn parses_toml_default_plane_and_workspace_planes() {
        let raw = r#"
key = "test-key"
default_plane = "gpu"

[workspace_planes]
"/srv/app" = "gpu"
"/srv/app//sub/" = "local"

[[execution_planes]]
id = "gpu"
"#;
        let cfg = MoltenConfig::parse_str(raw, Some("toml")).expect("parse TOML routing config");
        assert_eq!(cfg.default_plane.as_deref(), Some("gpu"));
        assert_eq!(cfg.normalized_default_plane().as_deref(), Some("gpu"));
        assert_eq!(
            cfg.workspace_planes.get("/srv/app").map(String::as_str),
            Some("gpu")
        );
        assert_eq!(
            cfg.workspace_planes
                .get("/srv/app//sub/")
                .map(String::as_str),
            Some("local")
        );
        assert_eq!(cfg.execution_planes.len(), 1);
        assert_eq!(cfg.execution_planes[0].id, "gpu");
    }

    #[test]
    fn parses_json_camel_case_plane_routing_aliases() {
        let raw = r#"{
            "key": "test-key",
            "defaultPlane": " local ",
            "workspacePlanes": {
                "C:\\repo\\app\\": " gpu ",
                "/": "local"
            },
            "executionPlanes": [{"id": "gpu"}]
        }"#;
        let cfg = MoltenConfig::parse_str(raw, Some("json")).expect("parse JSON routing config");
        assert_eq!(cfg.default_plane.as_deref(), Some(" local "));
        assert_eq!(cfg.normalized_default_plane().as_deref(), Some("local"));
        let normalized = cfg.normalized_workspace_planes();
        assert_eq!(
            normalized.get("C:/repo/app").map(String::as_str),
            Some("gpu")
        );
        assert_eq!(normalized.get("/").map(String::as_str), Some("local"));
    }

    #[test]
    fn parses_json_snake_case_plane_routing_aliases() {
        let raw = r#"{
            "key": "test-key",
            "default_plane": "gpu",
            "workspace_planes": {"/srv/work": "gpu"},
            "execution_planes": [{"id": "gpu"}]
        }"#;
        let cfg =
            MoltenConfig::parse_str(raw, Some("json")).expect("parse JSON snake_case aliases");
        assert_eq!(cfg.normalized_default_plane().as_deref(), Some("gpu"));
        assert_eq!(
            cfg.workspace_planes.get("/srv/work").map(String::as_str),
            Some("gpu")
        );
    }

    #[test]
    fn rejects_empty_and_invalid_default_plane() {
        let empty = MoltenConfig::parse_str("key = \"k\"\ndefault_plane = \"   \"\n", Some("toml"))
            .expect_err("empty default_plane must be rejected");
        assert_eq!(empty, "invalid config: default_plane must not be empty");

        let invalid =
            MoltenConfig::parse_str("key = \"k\"\ndefault_plane = \"Bad Plane\"\n", Some("toml"))
                .expect_err("invalid default_plane id must be rejected");
        assert!(
            invalid.contains("default_plane") && invalid.contains("must match"),
            "unexpected error: {invalid}"
        );
    }

    #[test]
    fn rejects_invalid_workspace_plane_id_and_bad_keys() {
        let bad_plane = r#"
key = "k"
[workspace_planes]
"/srv/app" = "Bad Plane"
"#;
        let err = MoltenConfig::parse_str(bad_plane, Some("toml"))
            .expect_err("invalid workspace plane id must be rejected");
        assert!(err.contains("workspace_planes"), "unexpected error: {err}");

        let empty_key = r#"
key = "k"
[workspace_planes]
"   " = "local"
"#;
        let err = MoltenConfig::parse_str(empty_key, Some("toml"))
            .expect_err("empty workspace key must be rejected");
        assert_eq!(
            err,
            "invalid config: workspace_planes key must be a non-empty path"
        );

        let control_key = r#"{
            "key": "k",
            "workspacePlanes": {"/srv/a\nb": "local"}
        }"#;
        let err = MoltenConfig::parse_str(control_key, Some("json"))
            .expect_err("control-char workspace key must be rejected");
        assert_eq!(
            err,
            "invalid config: workspace_planes key must be a non-empty path"
        );
    }

    #[test]
    fn rejects_undeclared_plane_references() {
        let undeclared_default = r#"
key = "k"
default_plane = "gpu"
[[execution_planes]]
id = "cpu"
"#;
        let err = MoltenConfig::parse_str(undeclared_default, Some("toml"))
            .expect_err("undeclared default_plane must be rejected");
        assert_eq!(
            err,
            "invalid config: default_plane references undeclared execution plane \"gpu\""
        );

        let undeclared_workspace = r#"
key = "k"
[workspace_planes]
"/srv/app" = "gpu"
[[execution_planes]]
id = "cpu"
"#;
        let err = MoltenConfig::parse_str(undeclared_workspace, Some("toml"))
            .expect_err("undeclared workspace plane must be rejected");
        assert_eq!(
            err,
            "invalid config: workspace_planes[\"/srv/app\"] references undeclared execution plane \"gpu\""
        );
    }

    #[test]
    fn local_plane_is_exempt_and_cross_check_requires_declared_planes() {
        let local_exempt = r#"
key = "k"
default_plane = "local"
[workspace_planes]
"/srv/app" = "local"
[[execution_planes]]
id = "gpu"
"#;
        let cfg = MoltenConfig::parse_str(local_exempt, Some("toml"))
            .expect("local plane must be exempt from declaration check");
        assert_eq!(cfg.normalized_default_plane().as_deref(), Some("local"));
        assert_eq!(
            cfg.normalized_workspace_planes()
                .get("/srv/app")
                .map(String::as_str),
            Some("local")
        );

        let no_declared = r#"
key = "k"
default_plane = "gpu"
[workspace_planes]
"/srv/app" = "gpu"
"#;
        let cfg = MoltenConfig::parse_str(no_declared, Some("toml"))
            .expect("declaration check is skipped without execution_planes");
        assert_eq!(cfg.normalized_default_plane().as_deref(), Some("gpu"));
    }

    #[test]
    fn legacy_driver_and_slot_plane_fields_still_parse() {
        let raw = r#"
key = "k"

[acp]
default_planes = ["local", "gpu"]
allowed_planes = ["local", "gpu"]

[dsh]
allowed_planes = ["local"]

[claude]
default_planes = ["local"]

[[reasoning_slots]]
id = "slot_a"
default_planes = ["local"]
allowed_planes = ["local", "gpu"]
"#;
        let cfg = MoltenConfig::parse_str(raw, Some("toml"))
            .expect("legacy driver and slot plane fields must keep parsing");
        assert_eq!(
            cfg.acp.default_planes,
            Some(vec!["local".to_string(), "gpu".to_string()])
        );
        assert_eq!(
            cfg.acp.allowed_planes,
            Some(vec!["local".to_string(), "gpu".to_string()])
        );
        assert_eq!(cfg.dsh.allowed_planes, Some(vec!["local".to_string()]));
        assert_eq!(cfg.claude.default_planes, Some(vec!["local".to_string()]));
        assert_eq!(cfg.reasoning_slots.len(), 1);
        assert_eq!(
            cfg.reasoning_slots[0].default_planes,
            Some(vec!["local".to_string()])
        );
        assert_eq!(
            cfg.reasoning_slots[0].allowed_planes,
            Some(vec!["local".to_string(), "gpu".to_string()])
        );
    }

    #[test]
    fn normalized_default_plane_does_not_fall_back_to_driver_fields() {
        let raw = r#"
key = "k"
[acp]
default_planes = ["local", "gpu"]
"#;
        let cfg = MoltenConfig::parse_str(raw, Some("toml")).expect("parse legacy driver defaults");
        assert_eq!(
            cfg.acp.default_planes,
            Some(vec!["local".to_string(), "gpu".to_string()])
        );
        assert_eq!(cfg.normalized_default_plane(), None);
    }

    #[test]
    fn normalized_workspace_planes_normalizes_keys_and_trims_values() {
        let mut cfg = MoltenConfig::default();
        cfg.workspace_planes
            .insert("/srv/app//sub/".into(), " gpu ".into());
        cfg.workspace_planes
            .insert("C:\\Repo\\App\\".into(), " local ".into());
        cfg.workspace_planes.insert("///".into(), "local".into());
        let normalized = cfg.normalized_workspace_planes();
        assert_eq!(
            normalized.get("/srv/app/sub").map(String::as_str),
            Some("gpu")
        );
        assert_eq!(
            normalized.get("C:/Repo/App").map(String::as_str),
            Some("local")
        );
        assert_eq!(normalized.get("/").map(String::as_str), Some("local"));
    }

    #[test]
    fn default_config_omits_unset_plane_fields_when_serialized() {
        let value =
            serde_json::to_value(MoltenConfig::default()).expect("serialize default config");
        assert!(value.get("defaultPlane").is_none());
        assert!(value.get("workspacePlanes").is_none());
        let acp = value
            .get("acp")
            .and_then(Value::as_object)
            .expect("acp object");
        assert!(acp.get("defaultPlanes").is_none());
        assert!(acp.get("allowedPlanes").is_none());
        let dsh = value
            .get("dsh")
            .and_then(Value::as_object)
            .expect("dsh object");
        assert!(dsh.get("defaultPlanes").is_none());
        assert!(dsh.get("allowedPlanes").is_none());
        let claude = value
            .get("claude")
            .and_then(Value::as_object)
            .expect("claude object");
        assert!(claude.get("defaultPlanes").is_none());
        assert!(claude.get("allowedPlanes").is_none());
    }
}

#[cfg(test)]
mod wo_01_4_tests {
    use super::*;

    const SAMPLE_PUBKEY: &str = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIMockPublicKeyFixtureForUnitTests0123456789 test@molten";

    #[test]
    fn features_config_defaults_all_enabled() {
        let expected = FeaturesConfig {
            multi_plane: true,
            syscall_interceptors: true,
            vault_redaction: true,
            distributed_fabric: true,
        };
        assert_eq!(FeaturesConfig::default(), expected);
        assert_eq!(MoltenConfig::default().features, expected);
    }

    #[test]
    fn features_config_serde_inherits_true_defaults_and_respects_false_overrides() {
        let empty_toml = MoltenConfig::parse_str("", Some("toml")).expect("parse empty TOML");
        assert!(empty_toml.features.multi_plane);
        assert!(empty_toml.features.syscall_interceptors);
        assert!(empty_toml.features.vault_redaction);
        assert!(empty_toml.features.distributed_fabric);

        let empty_json = MoltenConfig::parse_str("{}", Some("json")).expect("parse empty JSON");
        assert!(empty_json.features.multi_plane);
        assert!(empty_json.features.syscall_interceptors);
        assert!(empty_json.features.vault_redaction);
        assert!(empty_json.features.distributed_fabric);

        let partial_toml = MoltenConfig::parse_str(
            r#"
[features]
vault_redaction = false
"#,
            Some("toml"),
        )
        .expect("parse partial TOML features");
        assert!(partial_toml.features.multi_plane);
        assert!(partial_toml.features.syscall_interceptors);
        assert!(!partial_toml.features.vault_redaction);
        assert!(partial_toml.features.distributed_fabric);

        let partial_json = MoltenConfig::parse_str(
            r#"{"features": {"distributedFabric": false}}"#,
            Some("json"),
        )
        .expect("parse partial JSON camelCase features");
        assert!(partial_json.features.multi_plane);
        assert!(partial_json.features.syscall_interceptors);
        assert!(partial_json.features.vault_redaction);
        assert!(!partial_json.features.distributed_fabric);
    }

    #[test]
    fn validate_with_state_dir_accepts_on_disk_authorized_keys() {
        let dir = tempfile::tempdir().expect("tempdir");
        fs::write(
            dir.path().join("authorized_keys"),
            format!("\n# registered operator key\n   \n{SAMPLE_PUBKEY}\n"),
        )
        .expect("write authorized_keys");

        let mut cfg = MoltenConfig {
            key: "   ".to_string(),
            ..Default::default()
        };
        assert_eq!(
            cfg.validate_with_state_dir(Some(dir.path())),
            Ok(Vec::new())
        );

        cfg.key = "CHANGE_ME".to_string();
        cfg.host = "0.0.0.0".to_string();
        assert_eq!(
            cfg.validate_with_state_dir(Some(dir.path())),
            Ok(Vec::new())
        );

        cfg.host = "127.0.0.1".to_string();
        let warnings = cfg
            .validate_with_state_dir(Some(dir.path()))
            .expect("loopback CHANGE_ME remains allowed with warning");
        assert!(!warnings.is_empty());
    }

    #[test]
    fn validate_with_state_dir_rejects_missing_empty_or_comment_only_authorized_keys() {
        let cases: &[(&str, Option<&str>)] = &[
            ("missing", None),
            ("empty", Some("")),
            ("comments_only", Some("\n  # comment line\n\t\n# another\n")),
        ];
        for (label, contents) in cases {
            let dir = tempfile::tempdir().expect("tempdir");
            if let Some(body) = contents {
                fs::write(dir.path().join("authorized_keys"), body).expect("write authorized_keys");
            }

            let mut cfg = MoltenConfig {
                key: String::new(),
                ..Default::default()
            };
            assert_eq!(
                cfg.validate_with_state_dir(Some(dir.path())),
                Err("invalid config: key must be a non-empty string".to_string()),
                "case={label}"
            );

            cfg.key = "CHANGE_ME".to_string();
            cfg.host = "0.0.0.0".to_string();
            let err = cfg
                .validate_with_state_dir(Some(dir.path()))
                .expect_err("non-loopback CHANGE_ME must fail without keys");
            assert!(
                err.contains("CHANGE_ME") && err.contains("0.0.0.0"),
                "case={label}, unexpected error: {err}"
            );
        }
    }

    #[test]
    fn validate_with_state_dir_keeps_configured_ssh_keys_precedence() {
        let empty_dir = tempfile::tempdir().expect("tempdir");

        let mut cfg = MoltenConfig {
            key: String::new(),
            ..Default::default()
        };
        cfg.auth.authorized_keys = vec![SAMPLE_PUBKEY.to_string()];
        assert_eq!(
            cfg.validate_with_state_dir(Some(empty_dir.path())),
            Ok(Vec::new())
        );

        cfg.key = "CHANGE_ME".to_string();
        cfg.host = "0.0.0.0".to_string();
        cfg.auth.authorized_keys.clear();
        cfg.auth.authorized_keys_file = Some("/nonexistent/custom_authorized_keys".to_string());
        assert_eq!(
            cfg.validate_with_state_dir(Some(empty_dir.path())),
            Ok(Vec::new())
        );
    }

    #[test]
    fn validate_without_state_dir_is_pure_and_fails_closed() {
        let mut cfg = MoltenConfig::default();
        let warnings = cfg
            .validate()
            .expect("loopback CHANGE_ME remains allowed with warning");
        assert!(!warnings.is_empty());

        cfg.key = "   ".to_string();
        assert_eq!(
            cfg.validate(),
            Err("invalid config: key must be a non-empty string".to_string())
        );
        assert_eq!(
            cfg.validate_with_state_dir(None),
            Err("invalid config: key must be a non-empty string".to_string())
        );

        cfg.key = "CHANGE_ME".to_string();
        cfg.host = "0.0.0.0".to_string();
        let err = cfg
            .validate()
            .expect_err("non-loopback CHANGE_ME must fail without configured keys");
        assert!(
            err.contains("CHANGE_ME") && err.contains("0.0.0.0"),
            "unexpected error: {err}"
        );
        assert_eq!(cfg.validate_with_state_dir(None), Err(err));

        cfg.auth.authorized_keys = vec![SAMPLE_PUBKEY.to_string()];
        assert_eq!(cfg.validate(), Ok(Vec::new()));

        cfg.auth.authorized_keys.clear();
        cfg.auth.authorized_keys_file = Some("/nonexistent/custom_authorized_keys".to_string());
        assert_eq!(cfg.validate(), Ok(Vec::new()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn qoder_default_models() -> Vec<String> {
        vec![
            "ultimate".to_string(),
            "auto".to_string(),
            "efficient".to_string(),
        ]
    }

    #[test]
    fn claude_code_config_alias_is_stream_cli_driver_config() {
        let alias: ClaudeCodeConfig = ClaudeDriverConfig::qoder_default();
        assert_eq!(alias.bin, "qodercli");
        let driver: ClaudeDriverConfig = alias;
        assert_eq!(driver.models, qoder_default_models());
    }

    #[test]
    fn qoder_default_profile_sets_stream_cli_defaults() {
        let cfg = ClaudeDriverConfig::qoder_default();
        assert_eq!(cfg.bin, "qodercli");
        assert!(cfg.args.is_empty());
        assert!(cfg.cwd.is_none());
        assert_eq!(cfg.effort, "high");
        assert_eq!(cfg.ephemeral_model.as_deref(), Some("efficient"));
        assert!(cfg.strict_mcp);
        assert!(cfg.disable_native_tools);
        assert_eq!(cfg.permission_mode, "bypassPermissions");
        assert_eq!(cfg.models, qoder_default_models());
        assert!(cfg.default_planes.is_none());
        assert!(cfg.allowed_planes.is_none());
    }

    #[test]
    fn default_config_uses_qoder_defaults_for_qoder_section() {
        let cfg = MoltenConfig::default();
        assert_eq!(cfg.qoder.bin, "qodercli");
        assert_eq!(cfg.qoder.models, qoder_default_models());
        assert!(cfg.qoder.disable_native_tools);
        assert!(cfg.qoder.strict_mcp);
        assert_eq!(cfg.qoder.ephemeral_model.as_deref(), Some("efficient"));
        assert!(cfg.qoder.default_planes.is_none());
        assert!(cfg.qoder.allowed_planes.is_none());
        assert_eq!(cfg.claude.bin, "claude");
    }

    #[test]
    fn parses_toml_qoder_upstream_with_qoder_defaults() {
        let raw = r#"
key = "k"
upstream = "qoder"
"#;
        let cfg = MoltenConfig::parse_str(raw, Some("toml")).expect("parse TOML qoder config");
        assert_eq!(cfg.upstream_kind(), UpstreamKind::ClaudeCode);
        assert!(cfg.upstream_kind().is_stateful_harness());
        assert!(cfg.is_qoder_upstream());
        assert_eq!(cfg.qoder.bin, "qodercli");
        assert_eq!(cfg.qoder.models, qoder_default_models());
        assert!(cfg.qoder.disable_native_tools);
        assert!(cfg.qoder.strict_mcp);
        assert_eq!(cfg.qoder.ephemeral_model.as_deref(), Some("efficient"));
        assert_eq!(cfg.qoder.effort, "high");
        assert_eq!(cfg.claude.bin, "claude");
        assert!(std::ptr::eq(
            cfg.effective_stream_cli_config("qoder"),
            &cfg.qoder
        ));
    }

    #[test]
    fn parses_toml_qoder_section_overrides() {
        let raw = r#"
key = "k"
upstream = "qoder"

[qoder]
bin = "/Applications/Qoder.app/Contents/MacOS/qoder"
args = ["--foo"]
ephemeral_model = "efficient"
disable_native_tools = true
strict_mcp = true
models = ["ultimate", "efficient"]
"#;
        let cfg = MoltenConfig::parse_str(raw, Some("toml")).expect("parse TOML [qoder] section");
        assert_eq!(
            cfg.qoder.bin,
            "/Applications/Qoder.app/Contents/MacOS/qoder"
        );
        assert_eq!(cfg.qoder.args, vec!["--foo".to_string()]);
        assert_eq!(cfg.qoder.ephemeral_model.as_deref(), Some("efficient"));
        assert!(cfg.qoder.disable_native_tools);
        assert!(cfg.qoder.strict_mcp);
        assert_eq!(
            cfg.qoder.models,
            vec!["ultimate".to_string(), "efficient".to_string()]
        );
        assert!(cfg.is_qoder_upstream());
    }

    #[test]
    fn parses_json_qoder_upstream_and_section() {
        let raw = r#"{
            "key": "k",
            "upstream": "qoder",
            "qoder": {
                "bin": "qodercli",
                "ephemeralModel": "efficient",
                "strictMcp": true,
                "disableNativeTools": true,
                "permissionMode": "bypassPermissions",
                "models": ["ultimate", "auto", "efficient"]
            }
        }"#;
        let cfg = MoltenConfig::parse_str(raw, Some("json")).expect("parse JSON qoder config");
        assert_eq!(cfg.upstream, "qoder");
        assert_eq!(cfg.upstream_kind(), UpstreamKind::ClaudeCode);
        assert!(cfg.is_qoder_upstream());
        assert_eq!(cfg.qoder.bin, "qodercli");
        assert_eq!(cfg.qoder.ephemeral_model.as_deref(), Some("efficient"));
        assert!(cfg.qoder.strict_mcp);
        assert!(cfg.qoder.disable_native_tools);
        assert_eq!(cfg.qoder.models, qoder_default_models());
    }

    #[test]
    fn json_config_without_qoder_section_uses_qoder_defaults() {
        let raw = r#"{"key": "k", "upstream": "qoder"}"#;
        let cfg = MoltenConfig::parse_str(raw, Some("json")).expect("parse JSON without qoder");
        assert_eq!(cfg.qoder.bin, "qodercli");
        assert_eq!(cfg.qoder.models, qoder_default_models());
        assert!(cfg.qoder.strict_mcp);
        assert!(cfg.qoder.disable_native_tools);
    }

    #[test]
    fn upstream_kind_parses_qoder_variants_as_stateful_claude_family() {
        for raw in [
            "qoder",
            "qodercli",
            "qoder-code",
            "qoder_code",
            " Qoder ",
            "QoderCLI",
        ] {
            assert_eq!(
                UpstreamKind::parse(raw),
                UpstreamKind::ClaudeCode,
                "raw={raw}"
            );
            assert!(UpstreamKind::parse(raw).is_stateful_harness(), "raw={raw}");
            assert!(is_qoder_upstream_name(raw), "raw={raw}");
        }
        assert!(!is_qoder_upstream_name("claude-code"));
        assert!(!is_qoder_upstream_name("acp"));
    }

    #[test]
    fn is_qoder_profile_matches_qoder_names_bins_and_rejects_claude() {
        let claude = ClaudeDriverConfig::default();
        for raw in ["qoder", "qodercli", "qoder-code", "qoder_code"] {
            assert!(claude.is_qoder_profile(raw), "raw={raw}");
        }
        assert!(!claude.is_qoder_profile("claude-code"));
        assert!(!claude.is_qoder_profile("acp"));

        for bin in [
            "qoder",
            "qodercli",
            "/usr/local/bin/qodercli",
            "/opt/bin/qoder",
            "/opt/bin/qoder.exe",
            "/Applications/Qoder.app/Contents/MacOS/QoderCLI",
            "/Applications/Qoder.app/Contents/MacOS/helper",
        ] {
            let driver = ClaudeDriverConfig {
                bin: bin.to_string(),
                ..Default::default()
            };
            assert!(driver.is_qoder_profile("claude-code"), "bin={bin}");
        }

        let claude_bin = ClaudeDriverConfig {
            bin: "/usr/local/bin/claude".to_string(),
            ..Default::default()
        };
        assert!(!claude_bin.is_qoder_profile("claude-code"));
    }

    #[test]
    fn effective_stream_cli_config_selects_qoder_config_for_qoder_upstream() {
        let mut cfg = MoltenConfig {
            upstream: "qoder".to_string(),
            ..Default::default()
        };
        assert!(cfg.is_qoder_upstream());
        assert_eq!(cfg.effective_stream_cli_config("qoder").bin, "qodercli");
        assert!(std::ptr::eq(
            cfg.effective_stream_cli_config("qoder"),
            &cfg.qoder
        ));
        assert!(std::ptr::eq(
            cfg.effective_stream_cli_config("qodercli"),
            &cfg.qoder
        ));
        assert!(std::ptr::eq(
            cfg.effective_stream_cli_config("claude-code"),
            &cfg.claude
        ));

        cfg.upstream = "claude-code".to_string();
        assert!(!cfg.is_qoder_upstream());

        cfg.claude.bin = "/opt/bin/qodercli".to_string();
        assert!(cfg.is_qoder_upstream());
    }

    #[test]
    fn rejects_invalid_qoder_plane_ids() {
        let raw = r#"
key = "k"
upstream = "qoder"

[qoder]
default_planes = ["Bad Plane"]
"#;
        let err = MoltenConfig::parse_str(raw, Some("toml"))
            .expect_err("invalid qoder plane id must be rejected");
        assert!(
            err.contains("qoder.default_planes"),
            "unexpected error: {err}"
        );
    }
}
