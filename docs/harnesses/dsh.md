# DeepSeek Harness（dsh）接入说明

本文描述 `dsh` **作为下游编码客户端**经 `molten`（可直连或经 `magpie` 等聚合网关转发）接入上游有状态推理运行时的协议特征、分流链路与校准规则。若需了解将 `dsh --profile acp` **作为 `molten` 上游第二推理后端**挂载与防环配置的机制，请同时参阅 [DRIVERS.md](../DRIVERS.md)。

## 1. 接入方式

```mermaid
flowchart LR
  D["dsh CLI (interactive / headless / --session-id)"] -->|"openai-completions (cordis.patch.yml)"| G["Optional Gateway (magpie :3425)"]
  G -->|"127.0.0.1:8318/v1 (or :8319/v1)"| M["molten"]
  M -->|"local_mcp + hook-gate / Cordis patch / claude --strict-mcp-config"| U["Upstream Runtime (acp / dsh --profile acp / claude-code / codex / gemini-api)"]
```

| 接入项 | 位置 / 配置说明 |
|---|---|
| 客户端入口 | 本机 `dsh` CLI（支持交互模式、无头批处理、`--json` 与 `--session-id <id>` 显式会话续接） |
| Profile 路由配置 | 可通过 `molten connect dsh` 一键写入 `~/.dsh/settings.json`（`providers.molten`）、`~/.dsh/molten.patch.yml` 与 `~/.dsh/mcp.json`，或在 `~/.dsh/profiles/<profile>/cordis.patch.yml` 中手工配置 `openai-completions` 提供方指向 `http://127.0.0.1:8318/v1`（并存端口如 `:8319/v1`）或前置 `magpie` 网关 |
| 会话头透传 | `dsh` 原生发送 `x-deepseek-harness-session-id`（已内置于 `CLIENT_SESSION_HEADERS`），无需额外代理配置即可实现多窗口精确分支隔离 |
| 同机双角色防环 | 当本机同时以 `dsh` 作为下游客户端、并在 `molten` 内开启 `[dsh] enabled = true` 作为第二推理后端时，`molten` 默认通过 `exclude_providers = ["magpie"]`（含 `magpie-*` / `magpie_*` 前缀族）与 `molten/*` 自环过滤阻断递归回指 |

## 2. 请求特征

| 方面 | 已观测协议特征 |
|---|---|
| 协议与扩展字段 | `POST /v1/chat/completions`（`stream: true`）；常携带 `stream_options`、`store`、`max_completion_tokens`（有状态 CLI 驱动下忽略）与按需 `reasoning_effort` |
| `system` 位置与演进 | `system` 位于 `messages[0]`；会话中途规则或状态变更可能折叠回 `messages[0]` 或作为中间动态 `system` 消息出现 |
| 客户端工具集 | 主会话通常携带约 24 个宿主工具（`apply_patch`、`bash`、`edit`、`glob`、`grep`、`job_*`、`read`、`read_image`、`skill`、`subagent*`、`todo_write`、`wait_agent`、`web_*`、`workflow`、`write` 等） |
| 尾随 `<system-reminder>` 与检查点 | 首轮及状态变更轮会在真实 `user` 消息之后追加独立纯 `<system-reminder>` 消息（含 `runtime-context`、`<available_skills>` 等）并在后续轮原位重放；压缩后的新窗口首条 `user` 由 `CHECKPOINT_PREAMBLE` 与 `<compacted-summary>...</compacted-summary>` 构成 |
| 工具读图与同端点旁路 | `read_image` 等工具在 `role: "tool"` 后追加合成 `user` 消息（`Attached image(s) from tool result:` + `image_url`）；检查点压缩（末条 `user` 附 `You are performing a CONTEXT CHECKPOINT COMPACTION.` 或真值头 `x-deepseek-harness-compact`）、标题生成/更新、`timeline-report` 与 `auto-review` 均复用主端点 |

## 3. 桥的处理链路

```mermaid
flowchart TD
  R["dsh Inbound Request"] --> D{"Header / Head 1-2 Paragraph Bypass Match?"}
  D -- "title / compaction / timeline-report / auto-review" --> E["Ephemeral session (read-only local_mcp_ro for large compaction)"]
  E --> C["Discard session immediately after reply"]
  D -- "Main dialogue" --> N1["Incremental instructions_fp diff + anchor live request to last non-reminder user"]
  N1 --> N2["Resolve BranchBook (continue / tool_resume / tool_interrupt / backend-switch)"]
  N2 --> N3["32 KiB guard + checkpoint boundary + 8 KiB spill/ + tool-image classify + 120s async_tool_args clamp"]
  N3 --> N4["Native tool lockdown + full MCP tool exposure + dual-ledger usage reconciliation"]
```

## 4. 校准点

| 校准项 | `molten` 通用管线规则 |
|---|---|
| 压缩与辅助旁路精确分流 | 识别末条 `user` 首 1-2 段 `You are performing a CONTEXT CHECKPOINT COMPACTION.`、段首 `You are now acting as a compaction engine` 或 `x-deepseek-harness-compact` 真值头为 `ephemeral compaction`（挂载只读 `local_mcp_ro.get_context_block`，零主分支污染）；同步分流标题生成/更新（`Update the session title from this JSON object:`）、`timeline-report` 与 `REVIEW_POLICY` `auto-review`；正文中普通引用上述短语不误判 |
| 检查点摘要与压缩边界 | 将 `This is an automatically generated checkpoint condensing an earlier span of the conversation` 归类为 `compaction-summary`，输出 `=== Compaction boundary ===` 划分 `before-compaction` / `after-compaction`，并在预算内优先保活内联摘要 |
| 尾随纯 `<system-reminder>` 锚定 | 将实时请求锚定在最后一条非纯 `<system-reminder>` 的真实 `user` 消息上，防止首轮在用户指令与尾随 `<available_skills>` 之间误插历史分隔符；超 32 KiB 时优先外置大体积技能目录而完整保留真实用户指令 |
| `read_image` 工具读图分流 | 识别 `read_image` / `read_file` 与合成行 `Attached image(s) from tool result:`：`image_direct = true` 走 `tool_resume` 带图直通；`image_direct = false` 走 `tool_interrupt`（`why = "tool-image"`），绝不误判为普通 `queued-user` 打断 |
| 长耗时工具 120s 护栏与白名单 | `async_tool_args` 自动将 `workflow` 置 `run_in_background: true`；对 schema 含 `timeoutMs` 且入参 `run_in_background != true` 的 `bash` / `pwsh`，将缺省/非有限正数或 `> 120,000 ms` 的 `timeoutMs` 写为 `120,000 ms`（已传 `run_in_background: true` 不改动）；仅在 schema 含 `timeout_ms` 且入参已传 `timeout_ms` `> 120,000 ms` 时，将 `job_output`（且 `wait: true`）与 `wait_agent` 的 `timeout_ms` 设为 `120,000 ms`（缺省不补）；全部只读与编辑工具均受 `NON_BG_TOOLS` 白名单保护 |
| `system` 增量更新与控制面拉取 | 会话中途变更 `system` 不破坏本体 `v=2` 轮次链，通过 `instructions_fp` 差量补发；剥离出的 `environment` / `memory` 与动态目录可由模型按需调用 `get_runtime_context` 与 `harness_control_plane` 获取 |
| `tool_choice` 与零幽灵 `cb-*` | `"none"` 时清空全部客户端与内建 MCP 工具（0 工具），超预算历史仅输出 `[omitted ...]` 占位，零幽灵 `cb-*` 引用 |
| 会话隔离、跨后端迁移与转义 | 复合作用域优先绑定 `x-deepseek-harness-session-id`；同一会话跨 `acp` / `dsh` 后端切换模型时自动执行 `why = "backend-switch"` 全量历史迁移；行首裸 `/` 经 `escape_leading_slash` 插入 `U+200B` |
| 双账本对账与 Trace 安全 | `window_usage` 保证每帧 `prompt_tokens > 0` 并通过 `magpie_estimated` / `magpie_deferred` 精确冲抵终局真实用量；外发 `[acp.trace]` 调试快照前须启用 `redact = true` |

## 5. 验证

离线契约与回归验证面（对应 [AGENTS.md](../../AGENTS.md) C1-C10 矩阵与 CI 接入守护）：

```sh
cargo test --workspace
cargo test -p molten --test harness_contracts
cargo test -p molten --test ci_guards
cargo test -p molten --test contracts
```

`dsh` 场景需持续覆盖的核心断言：
- C1：本文件精确 6 节标题、`mermaid` 图、目录索引 1:1 匹配及零个人路径/零 emoji 卫生校验。
- C2：首轮建分支无误插历史分隔符、全部客户端工具 + 4 内建工具完整暴露、跨轮续接与 `system` 增量变更命中 `continue`。
- C3：检查点压缩指令（含真/假 `x-deepseek-harness-compact` 头）、标题生成/更新、`timeline-report`、`auto-review` 全部分流至 `ephemeral` 并即销，且正文中引用短语的反例仍走主分支。
- C4：`CHECKPOINT_PREAMBLE` 生成 `=== Compaction boundary` 并优先保活内联，超 32 KiB 历史外置且尾随 `<system-reminder>` 不抢占真实用户请求。
- C5：`bash` 工具 `tool_suspend -> tool_replay -> tool_resume` 与 `>8 KiB` 溢写小票。
- C6：`read_image` 合成追问在 `image_direct = true / false` 两分支精确分流。
- C7：`workflow`（schema 含 `run_in_background`）自动后台化；schema 含 `timeoutMs` 且未传 `run_in_background: true` 的 `bash` / `pwsh` 将缺省/非正/`>120,000 ms` 的 `timeoutMs` 写为 `120,000 ms`；`job_output`（仅 `wait: true` 时）与 `wait_agent` 仅在 schema 含 `timeout_ms` 且已传值超 `120,000 ms` 时钳至 `120,000 ms`（缺省不补）；只读/编辑工具位于 `NON_BG_TOOLS`。
- C8：`tool_choice = "none"` 时 0 工具暴露且零幽灵 `cb-*`。
- C9：单轮与工具链每帧 `prompt_tokens > 0` 且终局对账累计精确等于上游真实用量。
- C10：作为上游副后端并存时，`dsh --profile acp` 无 `_meta` 回环工具调用、`ping` 心跳、防环过滤、跨后端 `backend-switch` 迁移及独立冷却隔离全部通过。

## 6. 已知限制

| 维度 | 限制说明 |
|---|---|
| 协议字段映射 | `max_completion_tokens` 在有状态 CLI 驱动模式下不裁剪上游单次生成上限；实时工具结果除 `image_direct = true` 路径外仅回传文本/JSON 小票 |
| 结构锚点演进 | 若后续 `dsh` 版本变更标题更新、压缩检查点、`timeline-report` 或 `auto-review` 的段首模板，需同步更新 `molten-core::anchors` 中的通用锚点 |
| 显式会话键缺失 | 若人工剥离了 `x-deepseek-harness-session-id` / `x-session-id` / `prompt_cache_key` / `body.user` 且两窗口首条 `user` 字节完全相同，协议层无法区分两者 |
| 空闲分支归档 | 超过 `archive_after_days`（默认 `30` 天）未活跃的主分支由后台 `sweep_runtime` 自动压缩迁入 `state.db` 的 `session_archives` 表 |
