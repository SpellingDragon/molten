# Qoder 接入说明

本文描述 Qoder 经 `molten`（可本机直连或经 `magpie` 等前置聚合网关转发）接入单后端或单进程多后端（`acp`、`dsh --profile acp`、`claude-code`、`gemini-api`、`codex`）有状态推理运行时的协议特征、处理链路与结构化校准点。

## 1. 接入方式

```mermaid
flowchart LR
  Q["Qoder (~/.qoder/settings.json)"] -->|"Chat Completions (stream: true)"| G["Optional Gateway (magpie :3425)"]
  G -->|"127.0.0.1:8318/v1 (or :8319/v1)"| M["molten"]
  M -->|"local_mcp + hook-gate / patch / --tools '' / claude --strict-mcp-config"| U["Upstream Runtime (acp / dsh / claude-code / codex / gemini-api)"]
```

| 接入项 | 位置 / 配置说明 |
|---|---|
| 客户端配置 | 在 `~/.qoder/settings.json` 中将自定义 OpenAI 兼容端点指向 `http://127.0.0.1:8318/v1`（与既有服务并存时可用 `:8319/v1`）或前置 `magpie` 地址 |
| 鉴权与会话透传 | `Authorization: Bearer molten_CHANGE_ME`；经 `magpie` 转发时推荐配置 `'header.X-Session-Id=${sessionId}'` 以精确隔离并行分支与子代理窗口 |
| 模型与双后端寻址 | 支持直接选择基础模型（如 `gemini-2.5-pro`、`deepseek-flash`）、带思考档位后缀模型（如 `deepseek-v4-pro-max`）或显式 `<backend>/<model>`；同一会话中途切换后端自动触发 `why = "backend-switch"` 全量历史迁移 |

## 2. 请求特征

| 方面 | 已观测协议特征 |
|---|---|
| 协议与会话作用域 | OpenAI Chat Completions（`stream: true`）；显式会话键取自 `CLIENT_SESSION_HEADERS`、`prompt_cache_key` 或 `body.user`，全部缺失时退化为首条 `user` 投影摘要（含多模态内容短哈希） |
| 工具与历史结果形态 | 标准工作区读写/检索/终端工具 + `Agent` + `Skill`；历史工具输出可表现为 `role: "tool"` 或携带 `tool_result` 的 `role: "user"` |
| 多模态图片 | `image_url`（远程 HTTPS URL 或内联 `data:` URL）；受 MIME 白名单（`png`/`jpeg`/`gif`/`webp`）、抓取超时与 `max_image_bytes` / `max_turn_media_bytes` 约束 |
| 同端点旁路与子代理 | 会话标题、输入建议、技能建议、会话摘要（`session-recap`）与内部压缩分叉均复用同一主端点；子代理（`Agent` / `Explore`）以独立 `system` 提示发起全新对话 |
| 压缩分叉与恢复窗口 | 压缩请求重放完整历史并在末尾追加内部压缩指令；压缩后的新窗口首条 `user` 依次拼接恢复文件快照、压缩摘要与压缩后近期原文尾段 |
| 易变上下文注入 | `<system-reminder>` 内含当前日期、`SessionStart`、`agentsMd`、Skill 目录、MCP 工具目录更新、Agent 类型表、记忆块以及含行内反引号示例的嵌套 `PostToolUse` 提醒 |
| 后台任务与终态通知 | 后台 `Bash` / `Agent` 首轮返回纯文本启动句柄与 `output_file`；任务完成后以 `<task-notification>` 标签注入后续 `user` 消息 |

## 3. 桥的处理链路

```mermaid
flowchart TD
  Q["Qoder Inbound Request"] --> T{"Header / Head 1-2 Paragraph Anchor Match"}
  T -- "session-title / suggestion / skill-suggestion / session-recap / compaction" --> E["Ephemeral session (read-only local_mcp_ro for large compaction) -> discard"]
  T -- "Sub-agent dialogue" --> S["New branch (why = new) with MCP readiness guard"]
  T -- "Main dialogue" --> M1["1. Ingest task-notification into state.db (tasks)"]
  M1 --> M2["2. Balanced volatile stripping (incl. historical skills) -> runtime slot + v=2 chain"]
  M2 --> M3["3. Resolve BranchBook: tool_resume / tool_interrupt / rewind / continue / replay / backend-switch"]
  M3 --> M4["4. Unconditional restored-snapshot externalization + 32 KiB tail guard + 8 KiB spill/ ticket"]
  M4 --> M5["5. 50ms/25ms coalesce + async_tool_args clamp + native tool lockdown + dual-ledger usage"]
```

## 4. 校准点

| 校准项 | `molten` 通用管线规则 |
|---|---|
| 压缩窗口与历史技能外置 | 全历史位置中已消费的技能快照无条件归为 `before-compaction`，恢复文件快照无视 32 KiB 门槛无条件外置；压缩分叉识别段首 `This message is an internal compaction instruction` 与 `CRITICAL: Respond with text only.` 多行列表指令并仅挂载只读 `local_mcp_ro.get_context_block` |
| 并行聚合窗与 `>8 KiB` 溢写 | 自适应 `50 ms` 上限 / `25 ms` 静默滑窗合并同轮并发工具调用；`<= 8,192 B` 结果直接内联，`> 8,192 B` 原子写入 `spill/spill-<hash>.txt` 并返回含 `total_lines`、`omitted_lines`、中段失败 `diagnostics`、`head` 与 `tail` 的有界 JSON 小票 |
| 轮中发言与当轮任务通知 | 解挂请求夹带真实新 `user` 文本/图片时触发 `tool_interrupt`；仅夹带纯 `<task-notification>`（包括宿主拼接在 `role: "tool"` 尾部的 `<system-reminder>` 任务通知块，同时保留 `PostToolUse` 提醒且对源码字面量零误判）时不打断当前工具链，自动剥离入库 `state.db` (`tasks`) 与 `tn-*.txt`，优先附载于最小清洁输出的存活工具结果且以 `<= 8 KiB` 整包安全预算防上游截断外置，当轮单次送达（记 `resumed_notices`） |
| 历史回退、断连回放与孤儿取消 | 历史前缀分叉自动终结旧挂起轮（`superseded by rewind`）；客户端断连但上游已完成时全文落盘 `context/<sessionId>/kept-reply.txt` 供单次无损 `replay` 并四路径即清；上游主动取消全部待决工具调用时记 `tool_orphan` |
| 跨天续接与 `get_runtime_context` | `runtime` 槽保留首轮基线与最新 `# Environment update`；多模态短哈希入链杜绝同文案换图碰撞；提取到 `environment` / `memory` 且 `tool_choice != "none"` 时注入 `get_runtime_context` 按需读取指引 |
| 就绪门禁、跨后端迁移与 LRU | `mcp_only = true` 下等待 `local_mcp` 完成 `tools/list` 就绪（耗尽重试返 `503 Retry-After: 2`）；跨后端切换模型自动以 `why = "backend-switch"` 重建目标后端完整上下文；闲置超 `max_live_mcp_sessions`（默认 `16`）的非忙池按 LRU 优雅退出 |
| `tool_choice` 与零幽灵 `cb-*` | `"none"` 时隐藏全部客户端与内建 MCP 工具（0 工具），超预算历史仅渲染 `[omitted ...]`，绝不生成不可读的 `cb-*` ID；具名工具选择仅过滤客户端工具并保留 4 个内建工具 |
| 旁路降档与前导 `/` 转义 | 非压缩旁路可通过 `ephemeral_effort` / `ephemeral_model` 主动降档（`compaction` 豁免）；`escape_leading_slash` 对裸行首 `/` 插入 `U+200B` 防止误触上游 CLI 内置斜杠命令 |
| 双账本对账与 Trace 脱敏 | `window_usage` 确保每帧单窗 `prompt_tokens > 0`，并以 `magpie_estimated` / `magpie_deferred` 对账终局真实 token 用量；外发 `[acp.trace]` 快照前必须启用 `redact = true` |

## 5. 验证

离线契约与回归验证面（对应 [AGENTS.md](../../AGENTS.md) C1-C10 矩阵与 CI 接入守护）：

```sh
cargo test --workspace
cargo test -p molten --test harness_contracts
cargo test -p molten --test ci_guards
cargo test -p molten --test contracts
```

Qoder 场景需持续覆盖的核心断言：
- C1：本文件精确 6 节标题、`mermaid` 图、目录索引 1:1 匹配及零个人路径/零 emoji 卫生校验。
- C2：主对话首轮建分支、全量客户端工具 + 4 内建工具暴露、跨轮易变块翻新命中 `continue`、`get_runtime_context` 指引精确开关。
- C3：`session-title` / `suggestion` / `skill-suggestion` / `session-recap` / `compaction` 走 `ephemeral` 隔离且主分支零污染，普通对话引用旁路短语仍走主分支。
- C4：恢复快照无条件外置、输出 `=== Compaction boundary`、超 32 KiB 历史保尾外置。
- C5：`tool_suspend -> tool_replay -> tool_resume` 完整状态转移与 `>8 KiB` 溢写小票诊断提取。
- C6：`Read` 工具读图在 `image_direct = true / false` 下分别走 `tool_resume` 或 `tool_interrupt (why = tool-image)`。
- C7：`Agent`（schema 含 `run_in_background` 属性时）自动后台化；`Bash` 缺省/非正 `timeout` 补 `120,000 ms`，超 `120,000 ms` 且支持 `run_in_background` 时转后台执行（保留原 `timeout` 数值，不支持后台参数时原样透传）；只读/编辑工具位于 `NON_BG_TOOLS` 白名单。
- C8：`tool_choice = "none"` 时 0 工具暴露且零幽灵 `cb-*` ID。
- C9：单轮与多轮工具链每帧 `prompt_tokens > 0` 且终局对账累计精确等于上游真实用量。
- C10：单进程 `acp` + `dsh` 双后端下切换模型触发 `why = "backend-switch"` 全量迁移且回环工具链不中断。

## 6. 已知限制

| 维度 | 限制说明 |
|---|---|
| 前缀改写与同步慢工具 | 修改历史本体前缀会触发新分支全量重灌；除自动后台化的 `Agent` 与长 `Bash` 外，未暴露后台参数的自定义同步慢工具仍受上游运行时单次等待上限约束 |
| 媒体预算与非文本工具结果 | 超出媒体预算或远程抓取失败的图片以降级说明占位；实时工具结果仅在 `image_direct = true` 时直通回传内联图片 |
| 客户端提示模板演进 | 若未来 Qoder 版本调整内部压缩、建议或任务摘要的段首提示文案，需同步在 `molten-core::anchors` 增补通用结构锚点 |
| 显式会话键缺失 | 未透传 `CLIENT_SESSION_HEADERS`、`prompt_cache_key` 或 `body.user` 且两个并行窗口首条 `user` 字节完全相同时，协议层无法区分两者 |
| 按需拉取自主性 | `molten` 通过内建工具描述与原生工具拒绝指引引导模型调用 `get_runtime_context` / `get_context_block`，但不在协议层强行劫持首轮 `tool_choice` |
