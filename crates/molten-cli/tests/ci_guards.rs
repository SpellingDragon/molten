use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use molten_core::config::{MoltenConfig, UpstreamKind};
use molten_drivers::acp::write_dsh_patch_file;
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

fn collect_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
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
            collect_rs_files(&path, out);
        } else if path.is_file() && path.extension().and_then(|s| s.to_str()) == Some("rs") {
            out.push(path);
        }
    }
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
