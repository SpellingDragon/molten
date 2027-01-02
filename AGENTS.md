# AGENTS.md

本文件面向人类贡献者与编码 Agent，定义 `molten` 的架构不变量、5-crate 工作区边界、CI 离线契约核对矩阵（C1-C10）、CI 接入守护门禁（`ci_guards` / `driver_contracts` / `harness_contracts`）、新下游客户端（Harness）校准 PR 流程，以及新上游 `ReasoningDriver` 的接入规范。

## 1. 核心架构原则

- **单一规范化协议投影**：`molten` 对下游接受 OpenAI Chat Completions、OpenAI Responses 与 Anthropic Messages 三种协议，但所有入口均在 `molten-core::protocol` 投影为同一规范化轮次表示；后续易变块剥离、摘要链计算、预算外置、工具回环与双账本用量对账均只针对该单一表示实现。
- **零客户端名路由层**：禁止新增按客户端品牌名称、`User-Agent` 或特定 SDK 名称硬编码分发的路由层或注册表模块（如 `harnesses.rs`）。各客户端的压缩指令、标题/建议/评审/报告旁路、工具读图合成追问与长耗时工具参数差异，一律提炼为 `molten-core::anchors` 与 `molten-core::history` 中的可泛化结构化协议锚点接入通用管线。
- **分平面控制流反转（推理在上游，执行面留客户端）**：上游运行时仅承担推理与规划，严禁绕过客户端直接改动工作区：
  - `acp` 驱动默认开启 `mcp_only = true`，写入 `<state-dir>/workspace/.agents/hooks.json`，由 `molten hook-gate` 拦截 `PreToolUse` 并回连 `POST /internal/hook`（仅放行 `call_mcp_tool`、`mcp_*` 与路径反穿越校验通过的 `/antigravity-cli/mcp/<server>/<file>` schema 读取）。
  - `dsh` 驱动（`dsh --profile acp`）默认开启 `mcp_only = true`，启动前自动生成 `<state-dir>/dsh-molten.patch.yml` 禁用全部 15 个内置插件（14 个 `tool-*` 插件加 `mcp-resources`）并写入 `<state-dir>/workspace/hooks.json`，同时为不携带每次调用 `_meta` 的 MCP 客户端提供按会话 1:1 绑定的回环令牌池。
  - `claude-code` 驱动默认强制 `--tools ""` 与 `--strict-mcp-config --mcp-config <loopback.json>` 关闭全部原生工具。
  - `codex` 驱动保留加载本地 `config.toml`（不用 `--ignore-user-config` / `--strict-config`），默认注入 29 项 `-c` 原生能力封锁覆盖与经预置 `trusted_hash` 信任的 `PreToolUse` 门禁（`molten hook-gate --dialect codex`），硬拒原生工具与非回环 MCP 调用；仅通过 `-c mcp_servers.*` 挂载 `molten mcp-stdio` 回环，并在 `strict_mcp = true` 下禁用 `CODEX_HOME/config.toml` 顶层其他 MCP server。
  - 所有宿主工具调用一律经 `molten mcp-stdio`（`POST /internal/mcp` + `x-bridge-mcp-token`，兼容 `x-molten-mcp-token`）挂起并交还下游客户端执行。
- **单进程多后端隔离、粘性容灾与防环**：当主后端（如 `acp`）与副后端（`[dsh] enabled = true`）同进程并存或经 `reasoning_slots` 编排时，每个后端运行在独立的 `BackendSlot` 中，各自维护模型目录、SQLite `state.db` 冷却账本（`backend_cooldowns`）与 MCP 会话池；主路由支持 `auto`/`default`、`-YYYYMMDD` 日期后缀剥离与同族直通，非 Gemini 命名的未知模型经内联平面后缀重试与节流刷新目录后仍未命中时严格返回 `400`、不泄漏至 `gemini-api`（挂载 `gemini-api` 时 `gemini-*`/`auto` 等可路由模型由其正常兜底）；触发 `fallback_slots` 故障转移后在健康备用槽位保持会话粘性，主槽位冷却到期不主动回切摧毁暖上下文；同一会话显式跨后端切模触发 `why = "backend-switch"` 全量历史迁移（经 Vault 脱敏）；模型发现层必须剔除 `exclude_providers` 前缀族（`magpie`、`magpie-*`、`magpie_*`）与 `molten/*` 自引用模型以阻断网关路由环路；上游缺失凭据或账号拒绝统一快速失败为 HTTP `424 Failed Dependency`。
- **模块化 5-crate 单向依赖与 SQLite WAL 单真相**：严格保持 crate DAG 依赖拓扑：`molten-core` 零内部 crate 依赖为底座；`molten-mcp`（回环 MCP 总线）与 `molten-drivers`（上游驱动适配器）并列且仅依赖 `molten-core`；`molten-server` 依赖 `molten-core`、`molten-drivers`、`molten-mcp`，承载 HTTP/SSE 传输、`TurnEngine` 调度与控制面 `control_mcp`；`molten-cli` 作为 CLI 与自举入口直接依赖全部 4 个内部 crate，禁止将 HTTP 监听或子进程管理回流进 `molten-core`。全部运行态持久化统一收口于单一 SQLite WAL 内核 `<state-dir>/state.db`（规范表涵盖 `session_branches` 单行增量 `UPSERT`、`session_events` 单调账本、`plane_templates`/`workspace_planes`/`plane_router_meta`/`plane_session_bindings`、`driver_known_sessions` 按 `slot_id` 隔离 `claude`/`qoder`/`codex`、`vault_handles` AEAD 句柄、`ssh_issued_tokens`/`ssh_client_tokens`、`backend_cooldowns` 与 `tasks`），严禁再引入模块外隐藏建表（如已退役的 `plane_router_ledger`）或独立驱动 JSON 文件（如已退役的 `codex-known-sessions.json`）。
- **显式会话作用域隔离**：所有主分支匹配与并发门禁均由复合作用域 `conversation_scope(opening, client_session_fp)` 界定。优先按顺序读取 `CLIENT_SESSION_HEADERS`（`x-magpie-session`、`x-session-id`、`session-id`、`session_id`、`x-conversation-id`、`x-opencode-session`、`x-claude-code-session-id`、`x-deepseek-harness-session-id`、`x-session-affinity`）、`prompt_cache_key`（含 Responses `previous_response_id`）与 `body.user`。当未携带任何显式会话键且两窗口首条 `user` 字节完全一致时，按协议边界视为同一作用域，不得凭启发式猜测拆窗。
- **统一认证 MCP 总线、四端互联与非本地 SSH 强鉴权（绝不越界代管执行与审批）**：`FeaturesConfig`（`multi_plane`、`syscall_interceptors`、`vault_redaction`、`distributed_fabric`）默认全 `true` 开箱即用（可显式配置 `false` 关闭）；统一自描述总线 `POST /v1/mcp`（及经同一认证总线承接的兼容路径 `POST /v1/planes/:plane_id/mcp`，客户端统一挂载 `molten mcp`）暴露 17 项 `molten_*` 控制工具（纯本地无分离平面时不暴露占位工作区工具，`molten_session_sync` 支持首拉尾部窗口一轮追平，多轮窗口 `/activate` 支持准确夺回）；北向 `McpPoolManager` 按 `ExecutionPlaneSpec` 净化工具 Schema 并在分离平面运行期剥离模型误传的子代理 `isolation` 参数，已挂载于 `ExecutionFabricRegistry`（`plane_endpoints` 直连标准 HTTP(S) MCP/`molten mcp-serve`/`ssh://` 或出站 `molten plane-worker`）的平面直接经标准 MCP JSON-RPC 2.0 分发（**绝不内置任意远程 Shell 命令执行器**），未挂载平面走 `tool_suspend` 锁定注入 `params` 回退控制端；引擎、工具池与统一总线共享唯一 `SessionVaultStore`（`ChaCha20-Poly1305` AEAD 加密落盘于 `state.db` + `vault.key`）与 `InterceptorChain`，父子代理自动共享 Vault 作用域，`spill/`、外置 `>32 KiB` `cb-*.txt` 与 failover 重放消息写盘或转发前必经脱敏，`state_api` 读取 `spill-*` 强制校验会话归属权。对北向模型发起的 `molten_*` 控制调用一律免注退回下游客户端审批，绝不在网关内部静默自执行。所有非本地 HTTP 流量（Hub 与 `molten mcp-serve` 共用 `molten-core::ssh_auth` + `molten-server::auth`）一律拒绝静态 `key`，强制要求纯 Rust `ssh-key` 内存 SSHSIG 公钥认证（默认 `token_ttl_secs = 0`，删除公钥即吊销）。

## 2. 客户端（Harness）校准 6 步 Pull Request 流程

当目标编码客户端的请求形态未被现有通用结构锚点完整覆盖时，按以下 6 步提交适配：

### Step 1：采集并脱敏报文特征

使用独立临时状态目录（`MOLTEN_DIR`）与临时端口启动隔离 `molten` 实例，必要时开启 `[acp.trace]`（外发前必须设 `redact = true`）采集入站报文、归一化链分歧与出站 blocks。重点记录：
- 下游协议入口（Chat Completions / Responses / Messages）与显式会话键来源。
- `system` / `developer` 指令更新方式与易变 `<system-reminder>` 标签结构。
- 旁路请求特征（标题、建议、压缩分叉、自动评审、进度报告等）及其首 1-2 段结构锚点。
- 压缩摘要边界格式、工具读图合成追问格式与长耗时工具名/超时参数名。

### Step 2：在通用管线补充结构化锚点

只在 `crates/molten-core` 中以通用结构特征实现校准（严禁按客户端名分支）：
- 易变块平衡剥离、历史技能外置与压缩边界识别：`crates/molten-core/src/history.rs`。
- 旁路段首分类、`read_image` 追问识别与长耗时工具 `async_tool_args` 120s 钳制/后台化：`crates/molten-core/src/anchors.rs`。
- 多协议入站/出站字段投影：`crates/molten-core/src/protocol.rs`。

### Step 3：补充离线契约与回归测试

为目标客户端在契约测试集（`crates/molten-cli/tests/contracts.rs`，由 `cargo test --test contracts` 驱动）与 `crates/molten-cli/tests/harness_contracts.rs`（`HARNESS_CONTRACTS` 注册表）中补充离线回归用例，覆盖 C1-C10 适用项：
- 主对话首轮建分支、全量客户端工具 + 4 内建工具暴露、跨轮续接（含易变块翻新与 `system` 增量更新）。
- 全部旁路请求 `ephemeral` 隔离以及普通对话引用旁路短语的反例防误伤。
- 压缩摘要边界与超过 32 KiB 历史外置。
- 工具挂起/重放/恢复与超过 8 KiB 工具结果溢写小票。
- 若存在工具读图追问，覆盖 `image_direct = true / false` 两分支。
- 若存在编排或长耗时命令工具，覆盖 120s 钳制/自动后台化与 `NON_BG_TOOLS` 只读/编辑白名单。

### Step 4：编写客户端文档并登记索引

1. 新建 `docs/harnesses/<id>.md`，必须包含以下精确 6 个二级标题、至少一个 `mermaid` 代码块，且禁止任何 ASCII/Unicode 框线图或 emoji：
   - `## 1. 接入方式`
   - `## 2. 请求特征`
   - `## 3. 桥的处理链路`
   - `## 4. 校准点`
   - `## 5. 验证`
   - `## 6. 已知限制`
2. 在 [docs/harnesses/README.md](docs/harnesses/README.md) 的对照表中登记 `(<id>.md)` 相对链接（C1 会校验索引链接与 `docs/harnesses/*.md` 文件集合严格 1:1 相等）。
3. 若改动涉及通用协议、驱动或运维字段，同步更新 [docs/PROTOCOLS.md](docs/PROTOCOLS.md)、[docs/DRIVERS.md](docs/DRIVERS.md)、[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) 或 [docs/OPERATIONS.md](docs/OPERATIONS.md)。

### Step 5：运行完整本地门禁

提交 PR 前必须在本机离线通过以下全部校验命令：

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo test -p molten --test ci_guards
cargo test -p molten --test driver_contracts
cargo test -p molten --test harness_contracts
cargo test -p molten --test contracts
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
```

### Step 6：提交 Pull Request

PR 描述应包含：
- 目标客户端名称、版本号及脱敏后的报文特征摘要。
- 新增与修改文件列表（含 `docs/harnesses/<id>.md`、`docs/harnesses/README.md` 与契约测试改动）。
- 上述本地门禁命令的通过结果。
- 如执行了真实上游联调，附脱敏后的观测记录（主分支复用、旁路隔离、工具回环、用量对账）。
- 自查确认无个人绝对路径、真实密钥、Cookie、原始对话日志或临时状态文件。

## 3. 核心特性核对矩阵（C1-C10）

| 编号 | 核对特性 | 关键断言 |
|---|---|---|
| C1 | 文档注册、契约完整性与仓库卫生 | 必需开源文件齐全；`LICENSE` 含 `MITNC-1.0` 与 SPDX 标识；`config.example.{toml,json}` 可无损解析且端口一致；`docs/harnesses/<id>.md` 与 `docs/harnesses/README.md` 严格 1:1 对应且每篇具备固定 6 节与 `mermaid` 图；全仓零个人路径、零泄露密钥模式、零 emoji，Markdown 零 ASCII/Unicode 框线符 |
| C2 | 首轮建分支、全量 MCP 暴露与跨轮续接 | 主会话创建单分支；`mcp_list` 含全部客户端工具 + 4 内建工具（`harness_control_plane`、`get_runtime_context`、`get_context_block`、`task_result`）；首轮无误插历史分隔符；运行时指引按条件开关；易变块翻新与 `system` 增量更新仍命中 `continue` |
| C3 | 旁路隔离与引用防误伤 | 标题、建议、技能建议、任务摘要、压缩分叉、`timeline-report`、`auto-review` 及 `x-deepseek-harness-compact` 真值头全部分流至 `ephemeral` 会话并即销；大压缩仅挂只读 `get_context_block`；主分支零污染；普通对话引用旁路短语仍走主分支 |
| C4 | 压缩检查点与 32 KiB 外置边界 | 压缩摘要归类为 `compaction-summary` 并生成 `=== Compaction boundary`；恢复文件快照与历史技能无条件外置；超 32 KiB 旧历史外置为 `[context-block id=cb-...]`；当前真实用户请求完整保活内联 |
| C5 | 工具挂起/重放/恢复与 >8 KiB 溢写 | `tool_suspend` 聚合返回工具调用；同报文重发走 `tool_replay` 不重复请求上游；>8 KiB 工具输出原子落盘 `spill/` 并经 `tool_resume` 回传含头尾预览与 `diagnostics` 的有界 JSON 小票 |
| C6 | 工具读图直通与降级分类 | `image_direct = true` 走 `tool_resume` 带图直通；`image_direct = false` 精确分类为 `tool_interrupt`（`why=tool-image`），不误判为 `queued-user` |
| C7 | 长耗时工具 120s 护栏与只读白名单 | `Agent` / `workflow` 自动置后台执行；长 `Bash` / `pwsh` / `wait_agent` / `job_output(wait:true)` 超时钳制至 `<= 120,000 ms`；只读与编辑工具均处于 `NON_BG_TOOLS` 白名单 |
| C8 | `tool_choice = "none"` 静默与零幽灵 `cb-*` | MCP 工具表为空（0 工具，含内建工具一并隐藏）；超长历史仅渲染 `[omitted ...]` 占位，绝不输出模型无法读取的幽灵 `cb-*` 块 ID |
| C9 | 单轮与工具链双账本用量对账 | 每帧客户端 `window_usage` 满足 `prompt_tokens > 0`；中间挂起/重放帧对计费账本记零；终局帧通过 `magpie_estimated` / `magpie_deferred` 差额冲抵，整链累计精确等于上游真实 token 用量 |
| C10 | 单进程双后端并存与 `dsh --profile acp` 验收 | `/health` 暴露 `backends[]` 多后端明细；`/v1/models` 合并 `acp` + `dsh` 模型并剔除 `exclude_providers` 前缀族与 `molten/*` 自环；支持裸模型名、`<backend>/<model>` 与档位后缀路由；无 `_meta` 的 MCP `tools/call` 与 `ping` 经按会话 1:1 令牌池真实子进程回环成功；同一 `X-Session-Id` 跨后端切模触发 `why=backend-switch` 迁移；冷却池按后端严格隔离 |

### 3.1 CI 守护与接入保障

每次 Push / Pull Request 先由独立 `guard` Job 运行以下离线守护（任一失败即阻断后续 `check` 矩阵），并在 `check` 矩阵中由 `cargo test --workspace --locked` 再跑全量回归：

| 守护测试 | 覆盖范围 | 强制保障 |
|---|---|---|
| `crates/molten-cli/tests/ci_guards.rs` | 全部 `UpstreamKind` 推理驱动、分布式工具路由、5-crate 架构与退役概念负锚 | 对新 `UpstreamKind` 枚举值编译期穷举报错；逐一验证规范名/别名解析、`docs/DRIVERS.md` / `docs/OPERATIONS.md` / `README*.md` / `AGENTS.md` 文档、`config.example.{toml,json}` 默认原生工具封锁与 `[features]` 默认全开、`doctor` 自检项、`router.rs` 注册、`dsh-molten.patch.yml` 15 插件禁用、单向依赖拓扑、禁止 `harnesses` 客户端路由层、阻断已退役概念回流生产源码与文档、远端执行面 `FabricToolTarget::ClientFallback` 精确目录匹配与参数零污染锚点，以及 CI workflow 必须保留全部守护命令 |
| `crates/molten-cli/tests/driver_contracts.rs` | `claude-code`、`gemini-api` 与 `codex` 离线伪上游契约 | `claude-code` 验证 `--tools ""` / `--strict-mcp-config` / `--mcp-config` 封锁、首轮 `--session-id` 与续轮 `--resume`、流式思考/文本增量与 usage 解析、会话 MCP 配置清理；`gemini-api` 验证 `generateContent` / `streamGenerateContent?alt=sse`、模型过滤、`429 retryDelay` 映射、schema 清洗与 `thinkingBudget`；`codex` 验证 `exec --json` 参数排布、无 `--ignore-user-config`/`--strict-config` 的本地配置保留、29 项原生封锁覆盖、带 `trusted_hash` 的 PreToolUse 门禁注入与 `hook-gate --dialect codex` 裁决、`strict_mcp` 下用户 MCP 禁用表与同名冲突别名注入、`mcp_servers` `-c` 注入与 `--session-id` 补齐、`resume <thread_id>` 续接与缺失 rollout 自愈、`usage` 净输入换算、`429` 限流映射及超时/取消 |
| `crates/molten-cli/tests/harness_contracts.rs` | 全部下游客户端接入（当前 `qoder` / `dsh`）及分布式 `A -> B -> C` 共存契约 | `HARNESS_CONTRACTS` 与 `docs/harnesses/*.md`、`docs/harnesses/README.md` 严格 1:1；逐 harness 校验 6 节 + Mermaid 文档、显式会话头、旁路样本与引用反例、纯 `<system-reminder>` 剥离、长耗时工具钳制/后台化、`read_image` 合成追问与纯文本反例，以及 `plane-worker` / `mcp-serve` 双模式下同构工作区工具直派 `C` 与客户端本地交互工具（如 `AskUserQuestion`、`ExitPlanMode`、`TodoWrite`）零参数污染自动回落 `A` |

新增或调整推理端实现或客户端接入时，必须同步更新 `ci_guards.rs`（`DRIVER_SPECS` 与 `exhaustive_driver_probe`）及 `harness_contracts.rs`（`HARNESS_CONTRACTS` 夹具），否则 CI 直接红灯。

## 4. 在 `crates/molten-drivers` 实现新 `ReasoningDriver`

新增上游推理运行时（非下游编码客户端）时，按以下契约在 `crates/molten-drivers` 扩展（当前内置驱动规范名：`acp`、`dsh`、`claude-code`、`gemini-api`、`codex`）：

1. **配置定义**：在 `crates/molten-core/src/config.rs` 的 `UpstreamKind` 枚举与 `MoltenConfig` 中增加驱动标识、别名与配置结构（提供 `Default`、`snake_case` / `camelCase` serde alias 与 fail-closed `validate` 校验）。
2. **驱动实现**：在 `crates/molten-drivers` 实现 `ReasoningDriver` 异步 trait（遵守工作区 `unsafe_code = "deny"`；仅允许 Unix 进程组 `proc_group` 受控封装）：
   - 管理子进程组生命周期、优雅关闭与 `cancel` 取消信号。
   - 实现会话创建、热恢复（`load_session`）或无状态请求转换，并按需声明 `uses_per_session_mcp_pool()`。
   - 上报准确的能力快照（`image_direct`、`safe_shutdown`）与上游真实 token 用量以支撑 C6 与 C9。
   - 若上游运行时具备原生工具，必须提供默认开启的原生工具封锁路径（CLI 参数禁用、配置补丁或 `PreToolUse` 钩子门禁）。
3. **注册、并存与自检**：在 `molten-server` 后端构造逻辑中注册 `BackendSlot`，处理上游缺凭据 `424` 映射与防环过滤，并在 `molten-cli` 的 `doctor` / `status` 中补齐可执行文件或凭据探测项。
4. **验证、CI 守护与文档**：在 `crates/molten-cli/tests/driver_contracts.rs` 补充离线伪上游契约测试（覆盖建连、续接、流式输出、取消、错误映射及回环 MCP 工具挂起恢复），在 `crates/molten-cli/tests/ci_guards.rs` 登记驱动规格与测试锚点，并同步更新 `config.example.toml`、`config.example.json`、[docs/DRIVERS.md](docs/DRIVERS.md) 与 [docs/OPERATIONS.md](docs/OPERATIONS.md)。

## 5. 仓库硬约束

- 工作区强制启用 `unsafe_code = "deny"`、`clippy::dbg_macro = "warn"`、`clippy::todo = "warn"`，CI 以 `-D warnings` 执行 Clippy 与 Rustdoc 校验。
- 禁止在任何文档、测试夹具或代码注释中写入个人机器绝对路径、真实密钥、会话令牌或生产对话日志。
- 禁止在未经用户明确授权的情况下重启本机正在服务的 `molten` 守护进程；开发联调与测试一律使用独立临时 `MOLTEN_DIR` 与临时回环端口。
- 严守开源文档卫生：零 emoji、零徽章墙、零 ASCII/Unicode 框线图（所有结构与时序图统一使用 `mermaid`）。
