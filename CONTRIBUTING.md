# Contributing to molten

本文说明 `molten` 的本地开发环境、5-crate 改动边界、离线质量门禁与 Pull Request 提交规范。核心架构不变量与 C1-C10 契约矩阵见 [AGENTS.md](AGENTS.md)。

## 环境要求

- Rust `stable` 工具链（见 `rust-toolchain.toml`，edition `2024`，MSRV `1.85`），并安装 `rustfmt` 与 `clippy` 组件。
- 构建与核心网关运行零 Node.js 依赖；HTTP 客户端统一使用 `rustls-tls`，不依赖系统 OpenSSL 头文件。
- 支持 macOS、Linux 与 Windows 构建；Unix 进程组信号监管（`setsid`）与敏感状态文件权限（`0700` / `0600`）按目标平台条件编译。

## 分支与改动边界

- 保持每个 PR 聚焦单一明确目标，避免顺带格式化或重构无关模块。
- 严守 5-crate 单向依赖 DAG：`molten-core` 为零内部依赖底座，`molten-mcp` 与 `molten-drivers` 并列且仅依赖 `molten-core`，`molten-server` 依赖前三者，`molten-cli` 依赖全部 4 个内部 crate，不得将 HTTP 路由或子进程细节回流至 `molten-core`；全部运行态持久化统一落盘至 `StateDb`（`<state-dir>/state.db`），禁止新增模块外隐藏表或独立 JSON 会话账本。
- 禁止引入按客户端品牌名或 `User-Agent` 硬编码分发的路由层；下游客户端协议特征统一沉淀为 `molten-core::anchors` 与 `molten-core::history` 中的可泛化结构锚点。
- 遵守工作区静态检查红线：`unsafe_code = "deny"`（除 `molten-drivers::proc_group` 等受控 Unix 进程组信号封装外），提交代码中不得残留 `dbg!` 或 `todo!`。

## 本地质量门禁

提交 PR 前必须在本机全部通过以下离线门禁（与 [.github/workflows/ci.yml](.github/workflows/ci.yml) 对齐）：

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo test --locked -p molten --test ci_guards
cargo test --locked -p molten --test driver_contracts
cargo test --locked -p molten --test harness_contracts
cargo test --locked -p molten --test contracts
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --locked
```

若需针对本机真实上游 CLI（如 `agy`、`dsh --profile acp` 或 `claude`）做端到端联调，必须指定独立的临时 `MOLTEN_DIR` 与临时回环端口，严禁覆写或未经授权重启本机正在服务的主实例。

## 常见贡献路径

### 1. 新增或校准下游编码客户端（Harness）

按 [AGENTS.md](AGENTS.md) 第 2 节的 6 步流程执行：
1. 在隔离目录开启 `redact = true` 采集报文结构特征。
2. 在 `molten-core` 补充通用结构锚点。
3. 在 `crates/molten-cli/tests/contracts.rs` 增加覆盖 C1-C10 适用断言的离线测试，并在 `crates/molten-cli/tests/harness_contracts.rs` 的 `HARNESS_CONTRACTS` 中登记该客户端的会话头、旁路/引用反例、易变提醒、长耗时工具与读图契约夹具。
4. 新增 `docs/harnesses/<id>.md`（固定 6 个二级标题 + 至少一个 `mermaid` 图）并在 [docs/harnesses/README.md](docs/harnesses/README.md) 登记 1:1 相对链接。
5. 通过全部本地门禁（含 `ci_guards` / `driver_contracts` / `harness_contracts` / `contracts`）后提交 PR。

### 2. 新增上游推理驱动（`ReasoningDriver`）

按 [AGENTS.md](AGENTS.md) 第 4 节与 [docs/DRIVERS.md](docs/DRIVERS.md) 实现配置结构、`ReasoningDriver` trait、默认开启的原生工具封锁机制（参数禁用、补丁文件或 `PreToolUse` 钩子）、防环与 `424` 缺凭据错误映射、`doctor`/`status` 自检项、`crates/molten-cli/tests/driver_contracts.rs` 离线伪上游契约测试及 `crates/molten-cli/tests/ci_guards.rs` 驱动规格登记，并同步更新 `config.example.toml`、`config.example.json` 与 `docs/`。

## 提交与开源隐私卫生（C1 强制门禁）

- 提交说明应清晰描述改动背景、设计取舍与验证结果。
- 严禁提交任何个人机器绝对路径、真实 API Key、网关密钥、Cookie、会话快照或未脱敏 trace 文件。
- 文档与配置示例统一使用 `<state-dir>`、`~/.config/molten`、`/path/to/repo` 与 `CHANGE_ME` / `molten_CHANGE_ME` 作为占位值。
- 仓库内严格保持零 emoji、零徽章墙，Markdown 文档内禁止使用 ASCII/Unicode 框线符（所有架构与状态图统一使用 `mermaid`）。

## 许可证

向本仓库提交的代码与文档贡献将随本项目一并以 **MITNC-1.0**（`SPDX-License-Identifier: LicenseRef-MITNC-1.0`，见 [LICENSE](LICENSE)）许可证条款发布。
