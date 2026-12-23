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
use crate::store::is_loopback_host;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum UpstreamKind {
    Acp,
    Dsh,
    ClaudeCode,
    GeminiApi,
}

impl UpstreamKind {
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "dsh" | "deepseek-harness" | "deepseek_harness" | "deepseek" => Self::Dsh,
            "claude-code" | "claude_code" | "claude" => Self::ClaudeCode,
            "gemini-api" | "gemini_api" | "apikey" | "gemini" => Self::GeminiApi,
            _ => Self::Acp,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Acp => "acp",
            Self::Dsh => "dsh",
            Self::ClaudeCode => "claude-code",
            Self::GeminiApi => "gemini-api",
        }
    }

    pub fn is_stateful_harness(self) -> bool {
        matches!(self, Self::Acp | Self::Dsh | Self::ClaudeCode)
    }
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
    #[serde(alias = "default_planes")]
    pub default_planes: Option<Vec<String>>,
    #[serde(alias = "allowed_planes")]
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
    #[serde(alias = "default_planes")]
    pub default_planes: Option<Vec<String>>,
    #[serde(alias = "allowed_planes")]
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
    #[serde(alias = "default_planes")]
    pub default_planes: Option<Vec<String>>,
    #[serde(alias = "allowed_planes")]
    pub allowed_planes: Option<Vec<String>>,
}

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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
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
    pub models: Vec<String>,
    #[serde(alias = "fallback_slots")]
    pub fallback_slots: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none", alias = "default_planes")]
    pub default_planes: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none", alias = "allowed_planes")]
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
    #[serde(alias = "gemini_api")]
    pub gemini_api: GeminiApiConfig,
    pub capabilities: Option<CapabilityOverrides>,
    pub features: FeaturesConfig,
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
            gemini_api: GeminiApiConfig::default(),
            capabilities: None,
            features: FeaturesConfig::default(),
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

    pub fn has_dsh_secondary(&self) -> bool {
        self.dsh.enabled && self.upstream_kind() != UpstreamKind::Dsh
    }

    pub fn default_capabilities(&self) -> CapabilitySnapshot {
        CapabilitySnapshot::from_overrides(&[
            self.acp.capabilities.as_ref(),
            self.capabilities.as_ref(),
        ])
    }

    pub fn dsh_capabilities(&self) -> CapabilitySnapshot {
        CapabilitySnapshot::from_overrides(&[
            self.dsh.capabilities.as_ref(),
            self.capabilities.as_ref(),
        ])
    }

    pub fn validate(&self) -> Result<Vec<String>, String> {
        let key = self.key.trim();
        if key.is_empty() {
            return Err("invalid config: key must be a non-empty string".to_string());
        }
        if key == "CHANGE_ME" {
            if !is_loopback_host(Some(&self.host)) {
                return Err(format!(
                    "refusing default CHANGE_ME key on non-loopback host \"{}\"",
                    self.host
                ));
            }
            return Ok(vec![
                "using default CHANGE_ME key on loopback host".to_string(),
            ]);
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
