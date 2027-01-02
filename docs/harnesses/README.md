# Harness 接入说明

`molten` 在入口层统一接受 OpenAI Chat Completions、OpenAI Responses 与 Anthropic Messages 三种协议，投影至单一规范化轮次表示，并调度至单后端或同进程多后端推理运行时（`acp`、`dsh --profile acp`、`claude-code`、`gemini-api`、`codex`）。本目录登记已完成结构锚点校准与离线契约验证的下游编码客户端。核心协议规范见 [PROTOCOLS.md](../PROTOCOLS.md)，上游驱动与多后端并存规范见 [DRIVERS.md](../DRIVERS.md)。

```mermaid
flowchart LR
  Q["Qoder (~/.qoder/settings.json)"] -->|"Chat Completions"| G["Optional Gateway (magpie :3425)"]
  D["dsh (~/.dsh/profiles/*/cordis.patch.yml)"] -->|"openai-completions"| G
  G -->|"127.0.0.1:8318/v1 (or :8319/v1)"| M["molten"]
  M -->|"acp / dsh --profile acp / claude-code / gemini-api / codex"| U["Upstream Reasoning Runtime(s)"]
```

| 维度 | [Qoder](qoder.md) | [DeepSeek Harness（dsh）](dsh.md) |
|---|---|---|
| 客户端接入配置 | `~/.qoder/settings.json`（支持 `molten connect qoder`）->（可选 `magpie`）-> `molten` | `~/.dsh/settings.json`（支持 `molten connect dsh`）或 `~/.dsh/profiles/<profile>/cordis.patch.yml` ->（可选 `magpie`）-> `molten` |
| 会话作用域标识 | 前置网关透传 `X-Session-Id` / `x-magpie-session` 或 `prompt_cache_key` | 原生携带 `x-deepseek-harness-session-id`（位于 `CLIENT_SESSION_HEADERS`） |
| `system` 形态与变更 | 顶层或首条 `system`；环境规则常以 `<system-reminder>` 注入 `user` | 位于 `messages[0]`；会话中途可原位折叠更新或追加动态 `system` |
| 易变上下文剥离 | 多类嵌套 `<system-reminder>`（含行内反引号标签；按条件附 `get_runtime_context` 指引） | 真实 `user` 后尾随纯 `<system-reminder>`（`runtime-context` / `<available_skills>`；保尾不抢占真实请求） |
| 压缩与恢复边界 | 识别段首与 `CRITICAL: Respond with text only.` 多行压缩指令；无条件外置恢复文件快照与历史技能 | 识别 `CONTEXT CHECKPOINT COMPACTION.` / `x-deepseek-harness-compact` 真值头与 `CHECKPOINT_PREAMBLE` 边界 |
| 旁路隔离（`ephemeral`） | `session-title` / `suggestion` / `skill-suggestion` / `session-recap` / `compaction` | `session-title`（生成与更新）/ `compaction` / `timeline-report` / `auto-review` |
| 后台任务与 120s 护栏 | `Agent` 与长 `Bash` 自动后台化，`tool_resume` 当轮搭车送达 `<task-notification>` | `workflow` 自动后台化，`bash` / `pwsh` / `job_output` / `wait_agent` 120s 钳制，`read_image` `tool-image` 分类 |
| 双后端切模迁移 | 同一会话在 `acp/*` 与 `dsh/*` 间切模自动触发 `why = "backend-switch"` 全量历史迁移 | 同一 `--session-id` 跨后端切模自动迁移；同机启用 `[dsh]` 副后端时由防环过滤阻断自引用 |

所有客户端文档均严格遵循固定 6 节契约：`接入方式 -> 请求特征 -> 桥的处理链路 -> 校准点 -> 验证 -> 已知限制`。新增或校准客户端适配时，按 [AGENTS.md](../../AGENTS.md) 的 6 步流程在 `molten-core` 通用管线补充结构锚点、在 `crates/molten-cli/tests/harness_contracts.rs` 的 `HARNESS_CONTRACTS` 登记客户端夹具并同步 `docs/harnesses/<id>.md` 与本文表格，通过 `C1-C10` 及 `ci_guards` / `harness_contracts` 全部离线门禁后提交 Pull Request。
