use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use molten_core::config::{MoltenConfig, UpstreamKind};
use molten_drivers::acp::write_dsh_patch_file;
use regex::Regex;
use tempfile::tempdir;

#[derive(Clone, Copy)]
struct DriverSpec {
    kind: UpstreamKind,
    canonical: &'static str,
    variant_ident: &'static str,
    aliases: &'static [&'static str],
    stateful: bool,
    doctor_check: &'static str,
    driver_module_marker: &'static str,
    offline_test_marker: &'static str,
}

const DRIVER_SPECS: &[DriverSpec] = &[
    DriverSpec {
        kind: UpstreamKind::Acp,
        canonical: "acp",
        variant_ident: "Acp",
        aliases: &["agy"],
        stateful: true,
        doctor_check: "upstream_acp",
        driver_module_marker: "pub mod acp;",
        offline_test_marker: "fake_acp_driver.py",
    },
    DriverSpec {
        kind: UpstreamKind::Dsh,
        canonical: "dsh",
        variant_ident: "Dsh",
        aliases: &["deepseek-harness", "deepseek_harness", "deepseek"],
        stateful: true,
        doctor_check: "upstream_dsh",
        driver_module_marker: "AcpHarnessDriver::new_dsh",
        offline_test_marker: "fake_dsh_cli.py",
    },
    DriverSpec {
        kind: UpstreamKind::ClaudeCode,
        canonical: "claude-code",
        variant_ident: "ClaudeCode",
        aliases: &["claude_code", "claude"],
        stateful: true,
        doctor_check: "upstream_claude",
        driver_module_marker: "pub mod claude_code;",
        offline_test_marker: "driver_contract_claude_code",
    },
    DriverSpec {
        kind: UpstreamKind::GeminiApi,
        canonical: "gemini-api",
        variant_ident: "GeminiApi",
        aliases: &["gemini_api", "apikey", "gemini"],
        stateful: false,
        doctor_check: "upstream_gemini_api",
        driver_module_marker: "pub mod gemini_api;",
        offline_test_marker: "driver_contract_gemini_api",
    },
    DriverSpec {
        kind: UpstreamKind::Codex,
        canonical: "codex",
        variant_ident: "Codex",
        aliases: &["openai-codex", "codex-cli"],
        stateful: true,
        doctor_check: "upstream_codex",
        driver_module_marker: "pub mod codex;",
        offline_test_marker: "driver_contract_codex",
    },
];

fn exhaustive_driver_probe(kind: UpstreamKind) -> (&'static str, &'static str) {
    match kind {
        UpstreamKind::Acp => ("acp", "Acp"),
        UpstreamKind::Dsh => ("dsh", "Dsh"),
        UpstreamKind::ClaudeCode => ("claude-code", "ClaudeCode"),
        UpstreamKind::GeminiApi => ("gemini-api", "GeminiApi"),
        UpstreamKind::Codex => ("codex", "Codex"),
    }
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("workspace root")
}

fn read_file(root: &Path, rel: &str) -> String {
    fs::read_to_string(root.join(rel)).unwrap_or_else(|e| panic!("read {rel}: {e}"))
}

fn collect_files_with_ext(dir: &Path, ext: &str, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    let mut sorted: Vec<PathBuf> = entries.filter_map(|e| e.ok().map(|x| x.path())).collect();
    sorted.sort();
    for path in sorted {
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if matches!(name, ".git" | "target" | ".DS_Store") {
            continue;
        }
        if path.is_dir() {
            collect_files_with_ext(&path, ext, out);
        } else if path.is_file() && path.extension().and_then(|s| s.to_str()) == Some(ext) {
            out.push(path);
        }
    }
}

fn collect_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
    collect_files_with_ext(dir, "rs", out);
}

fn rel_posix_path(root: &Path, path: &Path) -> String {
    path.strip_prefix(root)
        .unwrap_or(path)
        .components()
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join("/")
}

fn strip_cfg_test_modules(src: &str) -> &str {
    // Match `#[cfg(test)] mod ...` so standalone `#[cfg(test)]` helper items
    // placed above production code do not truncate the scanned production slice.
    let re = Regex::new(r"(?m)^\s*#\[cfg\(test\)\]\s*mod\s+").expect("cfg(test) mod regex");
    match re.find(src) {
        Some(m) => &src[..m.start()],
        None => src,
    }
}

fn is_token_boundary_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || ch == '_' || ch == '-'
}

fn contains_token_with_boundary(haystack: &str, token: &str) -> bool {
    haystack.match_indices(token).any(|(start, _)| {
        let before_ok = haystack[..start]
            .chars()
            .next_back()
            .is_none_or(|ch| !is_token_boundary_char(ch));
        let after_ok = haystack[start + token.len()..]
            .chars()
            .next()
            .is_none_or(|ch| !is_token_boundary_char(ch));
        before_ok && after_ok
    })
}

#[test]
fn ci_all_upstream_drivers_are_registered_documented_and_native_tool_locked_down() {
    let root = workspace_root();
    let drivers_doc = read_file(&root, "docs/DRIVERS.md");
    let operations_doc = read_file(&root, "docs/OPERATIONS.md");
    let readme_en = read_file(&root, "README.md");
    let readme_zh = read_file(&root, "README.zh-CN.md");
    let agents_doc = read_file(&root, "AGENTS.md");
    let drivers_lib = read_file(&root, "crates/molten-drivers/src/lib.rs");
    let server_router = read_file(&root, "crates/molten-server/src/router.rs");
    let cli_main = read_file(&root, "crates/molten-cli/src/main.rs");

    let mut all_rs = Vec::new();
    collect_rs_files(&root.join("crates"), &mut all_rs);
    let all_rs_corpus: String = all_rs
        .iter()
        .map(|p| fs::read_to_string(p).unwrap_or_default())
        .collect::<Vec<_>>()
        .join("\n");

    let defaults = MoltenConfig::default();
    let toml_example = MoltenConfig::load_from_path(&root.join("config.example.toml"))
        .expect("config.example.toml");
    let json_example = MoltenConfig::load_from_path(&root.join("config.example.json"))
        .expect("config.example.json");

    for cfg in [&defaults, &toml_example, &json_example] {
        assert!(cfg.acp.mcp_only, "acp.mcp_only must default to true");
        assert!(cfg.dsh.mcp_only, "dsh.mcp_only must default to true");
        assert!(
            cfg.claude.disable_native_tools && cfg.claude.strict_mcp,
            "claude-code must disable native tools and enforce strict MCP"
        );
        assert!(
            !cfg.gemini_api.api_base.trim().is_empty()
                && !cfg.gemini_api.api_key_env.trim().is_empty(),
            "gemini-api must declare a non-empty api_base and api_key_env"
        );
        assert!(
            cfg.codex.disable_native_tools && cfg.codex.strict_mcp,
            "codex must disable native tools and enforce strict MCP"
        );
        assert!(
            cfg.codex.mcp_tool_timeout_sec >= 120,
            "codex.mcp_tool_timeout_sec must cover long-running downstream tool execution"
        );
    }

    let mut seen_kinds = BTreeSet::new();
    let mut seen_canonicals = BTreeSet::new();
    let mut seen_test_markers = BTreeSet::new();
    for spec in DRIVER_SPECS {
        let (probed_canonical, probed_variant) = exhaustive_driver_probe(spec.kind);
        assert_eq!(
            probed_canonical, spec.canonical,
            "exhaustive canonical mismatch"
        );
        assert_eq!(
            probed_variant, spec.variant_ident,
            "exhaustive variant mismatch"
        );
        assert!(
            seen_kinds.insert(format!("{:?}", spec.kind)),
            "duplicate driver kind in specs"
        );
        assert!(
            seen_canonicals.insert(spec.canonical),
            "duplicate canonical driver name"
        );
        assert!(
            !spec.offline_test_marker.is_empty()
                && seen_test_markers.insert(spec.offline_test_marker),
            "each driver must own a unique non-empty offline test marker: {}",
            spec.canonical
        );
        assert!(
            !spec.aliases.is_empty(),
            "driver `{}` must declare at least one alias or canonical parse anchor",
            spec.canonical
        );
        assert!(
            drivers_doc.lines().any(|line| {
                line.trim_start().starts_with("## ") && line.contains(spec.canonical)
            }),
            "docs/DRIVERS.md must provide a dedicated section heading for `{}`",
            spec.canonical
        );

        assert_eq!(spec.kind.as_str(), spec.canonical, "as_str mismatch");
        assert_eq!(
            UpstreamKind::parse(spec.canonical),
            spec.kind,
            "parse canonical mismatch"
        );
        for alias in spec.aliases {
            assert_eq!(
                UpstreamKind::parse(alias),
                spec.kind,
                "alias `{alias}` must parse to {}",
                spec.canonical
            );
        }
        assert_eq!(
            spec.kind.is_stateful_harness(),
            spec.stateful,
            "stateful classification mismatch for {}",
            spec.canonical
        );

        for (doc_name, doc) in [
            ("docs/DRIVERS.md", &drivers_doc),
            ("docs/OPERATIONS.md", &operations_doc),
            ("README.md", &readme_en),
            ("README.zh-CN.md", &readme_zh),
            ("AGENTS.md", &agents_doc),
        ] {
            assert!(
                doc.contains(spec.canonical),
                "{doc_name} must document upstream driver `{}`",
                spec.canonical
            );
        }
        assert!(
            drivers_lib.contains("pub trait ReasoningDriver"),
            "crates/molten-drivers/src/lib.rs must declare ReasoningDriver"
        );
        assert!(
            all_rs_corpus.contains(spec.driver_module_marker),
            "driver module marker `{}` missing for `{}`",
            spec.driver_module_marker,
            spec.canonical
        );
        assert!(
            server_router.contains(&format!("UpstreamKind::{}", spec.variant_ident)),
            "crates/molten-server/src/router.rs must wire UpstreamKind::{}",
            spec.variant_ident
        );
        assert!(
            cli_main.contains(&format!("\"{}\"", spec.doctor_check)),
            "crates/molten-cli/src/main.rs doctor check missing `{}`",
            spec.doctor_check
        );
        assert!(
            all_rs_corpus.contains(spec.offline_test_marker),
            "missing offline driver contract test marker `{}` for `{}`",
            spec.offline_test_marker,
            spec.canonical
        );
    }
    assert_eq!(
        seen_kinds.len(),
        5,
        "all five UpstreamKind variants must be guarded"
    );

    let tmp = tempdir().expect("tempdir");
    let patch_path = write_dsh_patch_file(tmp.path(), &toml_example.dsh).expect("write dsh patch");
    let patch = fs::read_to_string(patch_path).expect("read dsh patch");
    for plugin in [
        "tool-bash",
        "tool-pwsh",
        "tool-jobs",
        "tool-fs",
        "tool-fs-search",
        "tool-skill",
        "tool-agent-team",
        "tool-subagent-control",
        "tool-subagent",
        "tool-subagent-fork",
        "tool-workflow",
        "tool-todo",
        "tool-goal",
        "tool-web",
        "mcp-resources",
    ] {
        assert!(
            patch.contains(&format!("- id: {plugin}\n  disabled: true")),
            "dsh-molten.patch.yml missing disabled plugin `{plugin}`"
        );
    }
}

#[test]
fn ci_workspace_dependency_topology_and_no_client_name_routing_layer() {
    let root = workspace_root();
    let members = [
        ("molten-core", vec![]),
        ("molten-mcp", vec!["molten-core"]),
        ("molten-drivers", vec!["molten-core"]),
        (
            "molten-server",
            vec!["molten-core", "molten-mcp", "molten-drivers"],
        ),
        (
            "molten-cli",
            vec![
                "molten-core",
                "molten-mcp",
                "molten-drivers",
                "molten-server",
            ],
        ),
    ];

    for (crate_dir, allowed) in &members {
        let manifest_path = root.join("crates").join(crate_dir).join("Cargo.toml");
        let manifest: toml::Value =
            toml::from_str(&fs::read_to_string(&manifest_path).expect("read Cargo.toml"))
                .unwrap_or_else(|e| panic!("parse {manifest_path:?}: {e}"));
        let mut internal = BTreeSet::new();
        for table in ["dependencies", "dev-dependencies"] {
            if let Some(deps) = manifest.get(table).and_then(toml::Value::as_table) {
                for dep in deps.keys().filter(|k| k.starts_with("molten-")) {
                    assert_ne!(dep, crate_dir, "{crate_dir} must not depend on itself");
                    internal.insert(dep.clone());
                }
            }
        }
        let allowed_set: BTreeSet<String> = allowed.iter().map(|s| (*s).to_string()).collect();
        assert_eq!(
            internal, allowed_set,
            "dependency topology guard failed for {crate_dir}"
        );
    }

    let mut rs_files = Vec::new();
    for entry in fs::read_dir(root.join("crates")).expect("read crates") {
        let src = entry.expect("crate entry").path().join("src");
        if src.is_dir() {
            collect_rs_files(&src, &mut rs_files);
        }
    }
    for path in &rs_files {
        let rel = path
            .strip_prefix(&root)
            .unwrap_or(path)
            .display()
            .to_string();
        assert!(
            path.file_name().and_then(|s| s.to_str()) != Some("harnesses.rs"),
            "forbidden client-name routing layer file: {rel}"
        );
        let content = fs::read_to_string(path).unwrap_or_default();
        assert!(
            !content.contains("mod harnesses") && !content.contains("harnesses::"),
            "forbidden client-name routing module reference in {rel}"
        );
    }
}

#[test]
fn ci_workflow_runs_dedicated_guard_gate_and_full_contract_suite() {
    let root = workspace_root();
    let workflow = read_file(&root, ".github/workflows/ci.yml");
    for needle in [
        "cargo fmt --all -- --check",
        "cargo clippy --workspace --all-targets --locked -- -D warnings",
        "cargo test --workspace --locked",
        "cargo test --locked -p molten --test ci_guards",
        "cargo test --locked -p molten --test driver_contracts",
        "cargo test --locked -p molten --test harness_contracts",
        "cargo test --locked -p molten --test contracts",
        "cargo doc --workspace --no-deps --locked",
    ] {
        assert!(
            workflow.contains(needle),
            "CI workflow is missing guard command: {needle}"
        );
    }
}

#[test]
fn ci_distributed_plane_client_ui_fallback_and_harness_guards_are_wired() {
    let root = workspace_root();
    let fabric_rs = read_file(&root, "crates/molten-mcp/src/fabric.rs");
    let pool_rs = read_file(&root, "crates/molten-mcp/src/pool.rs");
    let harness_contracts_rs = read_file(&root, "crates/molten-cli/tests/harness_contracts.rs");
    let contracts_rs = read_file(&root, "crates/molten-cli/tests/contracts.rs");

    for needle in [
        "pub enum FabricToolTarget",
        "ClientFallback",
        "pub fn classify_tool_target(",
        "pub fn has_endpoint_catalog(",
    ] {
        assert!(
            fabric_rs.contains(needle),
            "crates/molten-mcp/src/fabric.rs missing distributed catalog routing guard `{needle}`"
        );
    }

    for needle in [
        "FabricToolTarget::ClientFallback",
        "remote_mcp_schema_accepts_plane_key",
        "inject_remote_plane_arguments",
        "distributed_plane_routes_catalog_tools_to_c_and_suspends_client_only_ui_tools_without_param_pollution",
    ] {
        assert!(
            pool_rs.contains(needle),
            "crates/molten-mcp/src/pool.rs missing distributed client-tool fallback guard `{needle}`"
        );
    }

    for needle in [
        "distributed_workspace_tools",
        "client_only_interactive_tools",
        "harness_distributed_plane_coexistence_and_client_ui_fallback_contracts",
    ] {
        assert!(
            harness_contracts_rs.contains(needle),
            "crates/molten-cli/tests/harness_contracts.rs missing distributed harness guard `{needle}`"
        );
    }

    assert!(
        contracts_rs
            .contains("distributed_plane_executes_c_tools_and_suspends_client_ui_tools_to_a"),
        "crates/molten-cli/tests/contracts.rs missing distributed A->B->C E2E guard test"
    );
}

#[test]
fn ci_focused_convergence_features_default_on_and_notice_delivery_wired() {
    let root = workspace_root();
    let defaults = MoltenConfig::default();
    let toml_example = MoltenConfig::load_from_path(&root.join("config.example.toml"))
        .expect("config.example.toml");
    let json_example = MoltenConfig::load_from_path(&root.join("config.example.json"))
        .expect("config.example.json");

    for (label, cfg) in [
        ("MoltenConfig::default()", &defaults),
        ("config.example.toml", &toml_example),
        ("config.example.json", &json_example),
    ] {
        assert!(
            cfg.features.multi_plane
                && cfg.features.syscall_interceptors
                && cfg.features.vault_redaction
                && cfg.features.distributed_fabric,
            "{label} must enable all four FeaturesConfig flags by default, got {:?}",
            cfg.features
        );
    }

    let gitignore = read_file(&root, ".gitignore");
    for required_ignore in ["state.db", "vault.key", "authorized_keys"] {
        assert!(
            gitignore.lines().any(|line| line.trim() == required_ignore),
            ".gitignore missing required entry `{required_ignore}`"
        );
    }

    for (rel, needle) in [
        (
            "crates/molten-core/src/history.rs",
            "pub fn extract_trailing_tool_task_notifications(",
        ),
        (
            "crates/molten-server/src/engine.rs",
            "extract_trailing_tool_task_notifications(",
        ),
        (
            "crates/molten-core/src/spill.rs",
            "pub fn format_tool_output_with_inline_cap(",
        ),
        (
            "crates/molten-mcp/src/pool.rs",
            "format_tool_output_with_inline_cap(",
        ),
    ] {
        let src = read_file(&root, rel);
        let prod = strip_cfg_test_modules(&src);
        assert!(
            prod.contains(needle),
            "{rel} production code missing notice delivery anchor `{needle}`"
        );
    }
}

#[test]
fn ci_retired_storage_and_unauthenticated_plane_mcp_negative_anchors() {
    let root = workspace_root();
    let mut prod_files = Vec::new();
    let mut crate_dirs: Vec<PathBuf> = fs::read_dir(root.join("crates"))
        .expect("read crates dir")
        .filter_map(|e| e.ok().map(|x| x.path()))
        .collect();
    crate_dirs.sort();
    for crate_dir in crate_dirs {
        let src = crate_dir.join("src");
        if src.is_dir() {
            collect_rs_files(&src, &mut prod_files);
        }
    }
    prod_files.sort();
    assert!(!prod_files.is_empty(), "expected production .rs files");

    let forbidden_prod_substrings = [
        "CREATE TABLE IF NOT EXISTS plane_router_ledger",
        "INSERT INTO plane_router_ledger",
        "UPDATE plane_router_ledger",
        "plane_mcp_router_with_book",
        "pub fn plane_mcp_router(",
        "~/.claude/mcp.json",
        ".claude/mcp.json",
    ];
    let retired_json_ledgers = [
        "sessions.json",
        "session_planes.json",
        "session_transcripts.json",
        "ssh_tokens.json",
        "ssh_issued_tokens.json",
        "tasks.json",
        "claude-known-sessions.json",
    ];

    for path in &prod_files {
        let rel = rel_posix_path(&root, path);
        let content = fs::read_to_string(path).unwrap_or_else(|e| panic!("read {rel}: {e}"));
        let prod = strip_cfg_test_modules(&content);

        for needle in forbidden_prod_substrings {
            assert!(
                !prod.contains(needle),
                "production source {rel} contains retired/forbidden anchor `{needle}`"
            );
        }
        if rel != "crates/molten-core/src/planes.rs" {
            assert!(
                !prod.contains("plane_router_ledger"),
                "production source {rel} references retired `plane_router_ledger` outside one-time migration in planes.rs"
            );
        }
        if rel != "crates/molten-drivers/src/codex.rs" {
            assert!(
                !contains_token_with_boundary(prod, "codex-known-sessions.json"),
                "production source {rel} references retired `codex-known-sessions.json` outside one-time import in codex.rs"
            );
        }
        for legacy_file in retired_json_ledgers {
            assert!(
                !contains_token_with_boundary(prod, legacy_file),
                "production source {rel} references retired legacy JSON ledger `{legacy_file}`"
            );
        }
    }

    let control_mcp_src = read_file(&root, "crates/molten-server/src/control_mcp.rs");
    assert!(
        strip_cfg_test_modules(&control_mcp_src).contains("pub fn authenticated_plane_mcp_router("),
        "crates/molten-server/src/control_mcp.rs must define authenticated_plane_mcp_router"
    );
    let router_src = read_file(&root, "crates/molten-server/src/router.rs");
    assert!(
        strip_cfg_test_modules(&router_src).contains("authenticated_plane_mcp_router("),
        "crates/molten-server/src/router.rs must mount authenticated_plane_mcp_router"
    );

    let mut user_facing_files: Vec<String> = [
        "README.md",
        "README.zh-CN.md",
        "CONTRIBUTING.md",
        "GLOSSARY.md",
        "SECURITY.md",
        "benches/README.md",
        "config.example.toml",
        "config.example.json",
        "scripts/install.sh",
        "scripts/install.ps1",
        "site/index.html",
        "site/app.js",
        "site/styles.css",
    ]
    .into_iter()
    .map(String::from)
    .collect();

    let mut doc_paths = Vec::new();
    collect_files_with_ext(&root.join("docs"), "md", &mut doc_paths);
    assert!(!doc_paths.is_empty(), "expected markdown files under docs/");
    for path in doc_paths {
        user_facing_files.push(rel_posix_path(&root, &path));
    }

    let forbidden_doc_substrings = [
        "plane_router_ledger",
        "~/.claude/mcp.json",
        ".claude/mcp.json",
        "plane_mcp_router_with_book",
    ];
    let forbidden_doc_tokens = [
        "codex-known-sessions.json",
        "claude-known-sessions.json",
        "sessions.json",
        "session_planes.json",
        "session_transcripts.json",
        "ssh_tokens.json",
        "ssh_issued_tokens.json",
        "tasks.json",
    ];

    // AGENTS.md is intentionally excluded because it documents retired-concept prohibitions.
    for rel in &user_facing_files {
        let text = read_file(&root, rel);
        for needle in forbidden_doc_substrings {
            assert!(
                !text.contains(needle),
                "user-facing file {rel} references retired anchor `{needle}`"
            );
        }
        for token in forbidden_doc_tokens {
            assert!(
                !contains_token_with_boundary(&text, token),
                "user-facing file {rel} references retired anchor `{token}`"
            );
        }
    }
}
