# 上游推理驱动规范

`molten` 在 `crates/molten-drivers` 中通过异步 `ReasoningDriver` trait 对接多类上游推理运行时。顶层配置字段 `upstream`（兼容别名 `driver`）指定主推理驱动；当主驱动不为 `dsh` 且 `[dsh] enabled = true` 时，`molten` 在同一进程内并存挂载 `dsh` 作为第二推理后端。

## 1. 内置驱动总览

| `upstream` 值 | 兼容别名 | 传输协议 | 有状态分支 / 回环 MCP | 原生工具封锁机制 | 配额查询 `/v1/quota` |
|---|---|---|---|---|---|
| `acp` | `agy` | ACP v1 stdio JSON-RPC | 支持（`session/load` + 共享 `_meta` 令牌池） | `mcp_only = true` + `.agents/hooks.json` + `molten hook-gate` | 支持（`agy` profile） |
| `dsh` | `deepseek-harness`、`deepseek` | `dsh --profile acp` stdio JSON-RPC | 支持（`session/resume` + 按会话 1:1 令牌池） | `mcp_only = true` + `dsh-molten.patch.yml` 禁用 15 个内置插件（14 个 `tool-*` + `mcp-resources`）并配置 `workspace/hooks.json` | 不支持 |
| `claude-code` | `claude` | CLI `stream-json` | 支持（`--session-id` / `--resume` + 1:1 令牌池） | `--tools ""` + `--strict-mcp-config --mcp-config <loopback.json>` | 不支持 |
| `gemini-api` | `apikey`、`gemini` | HTTPS `v1beta` REST / SSE | 不支持（无状态直连） | 无上游原生工具 | 返回 `404` |
| `codex` | `openai-codex`、`codex-cli` | `codex exec --json` 子进程 JSONL（`resume` 续接） | 支持（`state.db` `driver_known_sessions` 持久化 `thread_id` + 按会话 `mcp-stdio` 令牌池） | 保留本地 `config.toml`，29 项 `-c` 原生能力封锁覆盖 + 预置信任的 `PreToolUse` 门禁 hook + 非回环 MCP 禁用/拦截 | 支持（`codex app-server` `account/rateLimits/read`） |

## 2. `acp` 驱动（别名 `agy`）

面向支持 Agent Client Protocol v1 的本地有状态 CLI（如 `agy acp`、`gemini --experimental-acp`、`codebuddy --acp`）。

### Profile 与命令行构造

- `profile` 缺省时：先判 `dsh`（`upstream` 为 `"dsh"`/`"deepseek-harness"`/`"deepseek_harness"`/`"deepseek"` 或可执行文件名等于 `dsh`）推断为 `dsh`；否则若 `upstream` 为 `"agy"` 或 `acp.bin` 可执行文件名包含 `"agy"`，推断为 `agy`；否则推断为 `generic`。
- `subcommand` 缺省时：`agy` profile 自动附带子命令 `"acp"`，`dsh` 与 `generic` profile 均不附加子命令（显式设置 `subcommand = ""` 可强制关闭）。
- `args` 默认 `["--dangerously-skip-permissions"]`；对接非 `agy` 的通用 ACP 运行时时应按目标 CLI 参数覆写。

### 会话生命周期、有界取消与进程组监管

驱动通过长连接 stdio JSON-RPC 调用以下 ACP 方法：
- `session/new`：新建上游会话并挂载 `local_mcp`（大型压缩旁路仅挂载只读 `local_mcp_ro`）。
- `session/load`：进程重启或空闲 MCP 子进程被 LRU 回收后，按原 `session_id` 热恢复持久化会话。
- `session/set_config_option` 或 `session/set_model`：当上游声明 `configOptions`（`uses_config_options` 为真）时优先经 `session/set_config_option` 按请求模型与思考档位动态切换模型，否则走 `session/set_model`。
- `session/prompt`：投递经 32 KiB 预算裁剪与行首 `/` 零宽转义后的 `PromptBlock` 序列。
- `session/cancel`：客户端断连、轮中打断（`tool_interrupt`）或历史回退（`rewind`）时取消在途推理（宽限时间由 `interrupt_cancel_ms` 控制，默认 `1,500 ms`）；驱动对 `session/cancel` 写通知与等待回收均施加 `2,000 ms` 有界超时（`CANCEL_NOTIFY_TIMEOUT_MS` / `CANCEL_GRACE_TIMEOUT_MS`），写帧中途发生连接异常时立即剔除损坏连接并经 `SpawnCleanupGuard` 防止泄漏孤儿子进程。
- `session/close`：销毁 `ephemeral` 旁路会话或已废弃分支。

Unix 平台通过 `setsid` 将上游 CLI 放入独立进程组，超时或服务退出时按 `SIGTERM -> 宽限等待 -> SIGKILL` 完整回收整棵子进程树。`mcp_only = true` 时：
- 启动前原子写入 `<state-dir>/workspace/.agents/hooks.json`，将 `PreToolUse` 指向 `<molten-bin> hook-gate --url http://127.0.0.1:<port>/internal/hook`。
- 发送首轮 `session/prompt` 前等待 `local_mcp` 完成 `tools/list` 握手（默认 `mcp_ready_wait_ms = 3,000`，重试 `mcp_ready_retries = 1`）。
- 活跃带 MCP 子进程的会话数超过 `max_live_mcp_sessions`（默认 `16`）时，按 LRU 向最久未用且非忙的池发送退出指令，同时保留 `BranchBook` 与 `context/` 外置块。

### 能力探测与覆写

`probe_on_start` 默认 `false`。可通过顶层 `[capabilities]` 或优先级更高的 `[acp.capabilities]` 显式覆写：
- `image_direct`（默认 `false`）：声明工具结果内联图片能否经 `tool_resume` 直通回传上游。
- `safe_shutdown`（默认 `true`）：声明回环 MCP 子进程是否支持优雅退出通知。

## 3. `dsh` 驱动（`dsh --profile acp`，别名 `deepseek-harness` / `deepseek`）

面向 DeepSeek Harness CLI 的 ACP 模式（`dsh --profile acp`），既可作为独立主驱动（`upstream = "dsh"`）运行，也可在 `upstream = "acp"` 下设置 `[dsh] enabled = true` 作为同进程第二推理后端运行。

### 启动参数、环境变量与原生插件封锁

驱动构造子进程命令的顺序为：

```sh
<dsh.bin> [<dsh.entry_script>] --profile <dsh.dsh_profile> --patch <state-dir>/dsh-molten.patch.yml [dsh.args...]
```

- 支持直接调用全局 `dsh` 二进制，或令 `bin = "node"` 并通过 `entry_script` 指定 `@deepseek-ai/dsh/lib/bin.js` 入口脚本。此外，服务启动装配阶段恒调用 `write_dsh_patch_file` 生成 `<state-dir>/dsh-molten.patch.yml`（写盘失败阻断驱动装配）并恒以 `--patch` 传入，生产不存在不带 `--patch` 的分支。
- 默认注入环境变量 `DSH_PERMISSION_MODE=danger-full-access`（避免无头 stdio 子进程卡在交互式终端确认），可选通过 `dsh.home` 覆写 `DSH_HOME`，并合并 `dsh.env` 自定义环境变量。`provider` 支持 `deepseek-official`（官方 API Key 路由）与 `deepseek-account`（复用本机 `dsh` 桌面端已登录的 DeepSeek Account 凭据，无需 `DEEPSEEK_API_KEY`；配合 `home` 指向桌面端 `DSH_HOME`）。
- **双层原生工具封锁（`mcp_only = true`）**：
  1. 启动前在 `<state-dir>/dsh-molten.patch.yml` 原子生成 Cordis 补丁文件，显式禁用 `dsh` 内置的全部 15 个原生插件——14 个 `tool-*` 插件（文件读写、编辑、Shell、Glob/Grep、Web、子代理与工作流执行插件）与第 15 个 `mcp-resources` 插件，并写入 `provider` 与 `default_model` 默认路由。
  2. 同时在隔离工作区写入 `<state-dir>/workspace/hooks.json`，挂载 `molten hook-gate` 作为纵深防御门禁。

### `configOptions` 模型/档位发现、防环过滤与会话回环

- **动态模型与档位协议**：`dsh --profile acp` 在 `session/new` 或 `session/resume` 响应的 `configOptions` 数组中返回可用模型（`value` 形如 JSON 二元组 `["deepseek-account", "deepseek-flash"]` 或 `["deepseek-official", "deepseek-v4-pro"]`）与思考档位选项（`off`、`low`、`high`、`max`）。切模与切档通过 ACP `session/set_config_option` 完成；若上游未返回动态目录则回退使用 `dsh.models` 静态种子列表。
- **防环过滤（Anti-Loop）**：当本机前置网关（如 `magpie`）将已注册的提供方与 `molten/*` 模型写回共享配置（如 `cordinate` / `dsh` 配置）时，`dsh` 的 `configOptions` 会重新上报这些条目。`molten` 在摄入模型目录时自动执行双重过滤：
  1. 剔除提供方名称匹配 `exclude_providers`（默认 `["magpie"]`）及其连字符/下划线前缀族（`magpie-*`、`magpie_*`）的全部条目。
  2. 无条件剔除模型 ID 以 `molten/` 开头的自引用条目。
- **按会话 1:1 回环令牌池与 `ping` 兼容**：与在每次 `tools/call` 中附带 `_meta` 路由令牌的 `agy` 不同，`dsh --profile acp` 发起的 MCP `tools/call` 不携带 `_meta` 且会发送 JSON-RPC `ping` 心跳。`dsh` 驱动启用 `uses_per_session_mcp_pool() = true`，为每个上游会话派生带 `--session-id <sid>` 与专属令牌的 `molten mcp-stdio` 实例，并在 `molten-mcp::stdio` 内原生响应 `ping`，实现零歧义的并发会话工具挂起与恢复。
- **热恢复与回退**：非 live 分支续接时优先调用 `session/resume`；若上游会话已被清理导致恢复失败，`TurnEngine` 自动回退为新建会话并重灌完整规范化历史（`resume_rebuild`）。

## 4. `claude-code` 驱动（别名 `claude`）

面向本机已登录或已配置凭据的 Claude Code CLI，以单轮无头流式 JSON 子进程结合会话续接参数运行：

```sh
claude -p \
  --output-format stream-json \
  --verbose \
  --include-partial-messages \
  [--permission-mode <mode>] \
  [--tools ""] \
  [--strict-mcp-config] \
  [--mcp-config <loopback.json>] \
  [--model <model>] \
  [--session-id <id> | --resume <id>] \
  [claude.args...]
```

- **原生工具封锁**：默认 `disable_native_tools = true`（传入 `--tools ""`）且 `strict_mcp = true`（传入 `--strict-mcp-config` 仅加载每会话生成的 `<loopback.json>`），确保全部工具调用均经 `molten mcp-stdio` 回环至下游客户端。
- **有状态续接、无竞态取消与中断恢复**：分离维护内存标记与数据库已知记录——新会话首次 `spawn` 传入 `--session-id <uuid>`，子进程拉起后立即在内存置 `session_started = true`（供取消/中断后转 `--resume` 重入，此处不写数据库）；首轮 prompt 成功完成后才调用 `record_known_session` 把会话 UUID 持久化到 `state.db` 的 `driver_known_sessions` 表，本轮失败则调用 `forget_known_session` 清除已知记录；后续无论是常规续轮还是 `tool_interrupt` 取消后重入，一律切换为 `--resume <uuid>`，消除 `--session-id` 重复占用冲突。驱动内部以统一 `CancelState` 互斥锁协同 `prompt` 与 `cancel`，彻底消除子进程拉起前或拉起窗口内收到 `cancel` 时的竞态逃逸。若上游本地会话文件损坏导致单会话 RPC 失败，`TurnEngine` 在首包发出前自动于同槽位基于 `BranchBook` 历史与最新请求体静默重建一次新会话重试（不计入槽位级熔断冷却）。
- **默认参数**：`bin = "claude"`、`effort = "high"`、`ephemeral_model = "claude-haiku-4-5"`、`permission_mode = "bypassPermissions"`、`models = ["claude-sonnet-4-6", "claude-opus-4-7", "claude-haiku-4-5"]`。
- 注：`claude` 下的 `effort` 字段当前不被 Claude Code CLI 驱动消费（不传推理档位参数）；`ephemeral_model` 写在 `[claude]` 下也不被旁路读取——旁路模型与档位统一由 `[acp].ephemeral_model` / `[acp].ephemeral_effort` 控制（`[dsh]` 下的 `ephemeral_*` 同理不生效）。

## 5. `gemini-api` 驱动（别名 `apikey` / `gemini`）

直接通过 HTTPS 调用 Google Generative Language `v1beta` 接口（默认 `api_base = "https://generativelanguage.googleapis.com/v1beta"`，密钥环境变量默认 `GEMINI_API_KEY`，超时默认 `300,000 ms`）：

- 非流式请求调用 `generateContent`，流式请求调用 `streamGenerateContent?alt=sse`。
- 无状态直连模式：不维护 `BranchBook`、不派生 `local_mcp`、不写 `context/` 外置块与任务台账；`GET /v1/quota` 固定返回 `404`。
- 严格防模型误漏：在多后端或槽位路由模式下，未命中其他后端目录的非 Gemini 未知模型绝不会兜底泄漏到 `gemini-api` 槽位。
- 请求预算裁剪：先按 `max_contents`（默认 `200`）截断历史轮次，再按 `max_body_bytes`（默认 `4 MiB`）裁剪消息体（至少保留末尾 2 条），并按 `max_latest_images`（`4`）、`max_image_bytes`（`8 MiB`）、`max_turn_media_bytes`（`12 MiB`）限制内联与远程抓取图片体积。
- Schema 清洗与思考预算：将下游 `tools[].function` 转换为 `functionDeclarations`（递归剥离 `$schema`、`additionalProperties`、`strict`）；将 `reasoning_effort` 在 `gemini-2.5` / `gemini-3` 系列上映射为 `thinkingConfig.thinkingBudget`（`low = 1024`、`medium = 8192`、`high = 24576`、`xhigh = 32768`）。
- 停止原因映射：当前按响应内容映射——含工具调用返回 `tool_calls`，非工具响应统一返回 `stop`；暂不读取上游 Gemini `candidates[].finishReason`，因此 `MAX_TOKENS -> length` 与 `SAFETY`/`RECITATION`/`BLOCKLIST`/`PROHIBITED_CONTENT -> content_filter` 映射当前不会发生。

## 6. `codex` 驱动（别名 `openai-codex` / `codex-cli`）

面向本机已通过 `codex login` 登录 ChatGPT 订阅（Plus / Pro 等）的 OpenAI Codex CLI，以无头 `codex exec --json` 子进程承载推理，复用 Codex 原生有状态 thread 与订阅额度，同时把全部宿主执行交还下游客户端：

```sh
codex exec --skip-git-repo-check --json \
  [<codex.args> ...] [-c <lockdown_mcp_and_hook_override> ...] [-m <model>] [-c model_reasoning_effort="<effort>"] \
  [resume <codex_thread_id> --all] -- -
```

- **参数顺序与 stdin 投递**：所有 `-c` 与 `-m` 一律置于 `resume` 之前（Codex CLI 的 session-flags 覆盖层只解析 `resume` 子命令之前的 `-c` 参数；`resume` 子命令本身不接受 `-s/--sandbox`，因此沙箱模式经 `-c sandbox_mode="read-only"` 注入）。末尾固定以 `-- -` 结尾，将本轮增量 prompt 从 stdin 写入并关闭管道。子进程默认工作目录取 `codex.cwd`，未配置时为 `<state-dir>/workspace`。

### 本地配置保留、原生工具封锁与 `CODEX_HOME`

设计原则是「禁用控制面与执行面，保留本地配置」，与 `agy` 的 `mcp_only` 思路一致：用户 `config.toml` 中的模型偏好、`memory`/`memories` 记忆加载与配置、`notify` 通知钩子、`CODEX_HOME` 下的 `auth.json` 登录态、`models_cache.json` 等照常生效，不传入 `--ignore-user-config` 或 `--strict-config`。

- **为什么不用 `--strict-config`**：`--strict-config` 会把 `config.toml` 中当前版本不认识的键直接判为错误并拒绝启动，保留本地配置加载时容易误伤用户的合法配置；控制面与执行面封锁改由「29 项 `-c` 配置硬关」与「可信 `PreToolUse` hook 兜底硬拒」双层组成，hook 对未在白名单内的工具调用一律输出 deny，不依赖配置键名在未来版本永远不变。
- **`CODEX_HOME` 选择**：与 `codex exec` 子进程实际 env 覆盖顺序一致，优先级为 `codex.codex_home` > 进程 `extra_env` 的 `CODEX_HOME` > `codex.env` 的 `CODEX_HOME` > 父进程环境变量 `CODEX_HOME` > `~/.codex`。驱动按同一目录读取其 `config.toml` 顶层 `mcp_servers` 表来计算禁用项与同名冲突。默认复用用户 `codex login` 写入的 `auth.json`，不要求额外 API Key；若显式指定独立的 `codex_home`，需先在该目录下完成登录。
- **29 项原生能力封锁（`disable_native_tools = true` 默认开启）**：注入以下 `-c` 覆盖（值为 TOML 字面量）：
  - 审批与沙箱：`approval_policy="never"`、`sandbox_mode="read-only"`、`web_search="disabled"`（`web_search` 为顶层字符串枚举）；
  - 功能开关关闭：`features.shell_tool=false`、`features.unified_exec=false`、`features.view_image=false`、`features.code_mode=false`、`features.multi_agent=false`、`features.multi_agent_v2=false`、`features.goals=false`、`features.default_mode_request_user_input=false`、`features.apply_patch_freeform=false`、`features.apps=false`、`features.plugins=false`、`features.remote_plugin=false`、`features.computer_use=false`、`features.browser_use=false`、`features.browser_use_external=false`、`features.in_app_browser=false`、`features.image_generation=false`、`features.sleep_tool=false`、`features.tool_suggest=false`、`features.memory_tool=false`、`features.web_search=false`、`features.standalone_web_search=false`、`features.request_permissions_tool=false`、`agents.enabled=false`；
  - 工具表内结构体开关（仅覆盖布尔子字段 `.enabled`）：`tools.update_plan.enabled=false`、`tools.experimental_request_user_input.enabled=false`。
  - **保留 `features.code_mode_host`**：不设 `features.code_mode_host=false`。部分模型（`tool_mode = CodeModeOnly`）会忽略 `features.code_mode=false` 并经 `functions.exec`（Code Mode）发起调用；Code Mode 宿主一旦关闭会直接报错导致回环 MCP 也无法调用。V8 Code Mode 沙盒本身无文件系统与网络权限，其内部嵌套 `tools.*` 调用同样汇入 Codex `ToolRouter` 并逐一触发 `PreToolUse` hook，由门禁统一裁决。`features.memory_tool=false` 只关闭本地记忆编辑工具，不影响 `memories` 记忆内容加载。
- **可信 `PreToolUse` 门禁 hook（`disable_native_tools = true` 时注入）**：通过 session-flags 层 `-c` 注入两条覆盖：
  - `hooks.PreToolUse`：`matcher="*"`，命令为 `'<molten 可执行文件>' hook-gate --dialect codex ...`（单引号 shell 转义；`<molten 可执行文件>` 取回环 `mcp-stdio` 条目的 `command`，缺省回退当前进程 `current_exe`），`timeout=10`，`onFailure="block"`（hook 异常或超时也阻断工具执行）。因为注入在 session-flags layer，其 Codex hook key 恒为 `/<session-flags>/config.toml:pre_tool_use:0:0`，与用户 `config.toml` 中未被信任的 `[[hooks.PreToolUse]]` 互不干扰。
  - `hooks.state`：为上述固定 key 预写 `{ trusted_hash = "sha256:<hex>", enabled = true }`，使 Codex 启动即视该 hook 为已信任，无需 `--dangerously-bypass-hook-trust`。`trusted_hash` 按 Codex `NormalizedHookIdentity` 规范化 JSON（键序固定）的 SHA-256 计算，与注入的 `command` 字符串严格一致。
  - **门禁放行规则**：`molten hook-gate --dialect codex` 在本地纯计算裁决，不回连 HTTP；`tool_name` 仅允许 MCP 工具且前缀精确匹配已放行 server（形如 `mcp__<name>__<tool>`，且 `<tool>` 非空，防止 `local_mcp_evil` 前缀穿透或裸 `mcp__local_mcp__`）。允许时输出 `{}`，拒绝时以退出码 `0` 输出 `{"hookSpecificOutput":{"hookEventName":"PreToolUse","permissionDecision":"deny","permissionDecisionReason":"..."}}`（不带顶层 `decision` 字段，符合 Codex 输出契约）。
  - **MCP 资源内建项同样收口**：`list_mcp_resources`、`list_mcp_resource_templates`、`read_mcp_resource` 等内建工具名不以 `mcp__` 开头，会被门禁一并拒绝，不会触碰宿主文件或外部 MCP 资源。
  - **项目层 MCP 的诚实边界**：Codex 对未信任项目的 `<cwd>/.codex/config.toml` 默认不加载；若用户在全局配置中显式信任了某项目，该项目层定义的 MCP server 可能仍被 Codex 拉起做工具列举，但其 `mcp__<server>__<tool>` 调用不在门禁白名单内会被拒绝执行。`disable_native_tools = false` 时不注入上述 29 项覆盖与门禁 hook（用于显式放开场景）。

### 回环 MCP 注入、工具挂起与恢复

- **`strict_mcp`（默认 `true`）控制非回环 MCP 可见性**：
  - 为 `true` 时，驱动读取生效 `CODEX_HOME/config.toml` **顶层** `mcp_servers` 表中所有 table 类型条目，将不在本次注入名单中的 server 合并为一条 `-c mcp_servers={ "<name>" = { enabled = false }, ... }`（置于各回环 `mcp_servers.<name>.*` 覆盖之前）。只写该顶层表中已存在的名字是因为 Codex `-c` 对表做递归合并且无法删除继承字段：对不存在或仅在未加载项目层中定义的名字写 `{ enabled = false }` 会造出既无 `command` 又无 `url` 的条目，触发 Codex `invalid transport` 启动失败。禁用表与精确白名单门禁配合，确保非回环 MCP 既不连接也不被执行；此模式下门禁 hook 只追加各回环 server 的 `--allow-mcp-server '<name>'`。
  - 为 `false` 时，不注入用户 MCP 禁用表，门禁 hook 改传 `--allow-all-mcp`：允许模型调用任何已连接的 `mcp__*` 工具（含用户 MCP），但只要 `disable_native_tools = true`，原生工具仍被门禁拒绝。
- **`-c mcp_servers` 注入**：驱动把 `SessionOpenOptions.mcp_servers` 中的每个服务转为 `mcp_servers.<name>.command`、`args`、`env`（内联表）、`.enabled=true`、`.default_tools_approval_mode="approve"`、`.tool_timeout_sec=<mcp_tool_timeout_sec>` 与 `.omit_tools_from=["deferred"]`（让回环工具签名直接出现在 Code Mode `exec` 的显式工具声明区）覆盖项；服务器名含 `.` 等非字母数字字符时使用 TOML 双引号键段转义（如 `mcp_servers."foo.bar".command=...`）。
  - **同名传输冲突自动改别名**：Codex 的 `-c` 递归合并无法清除用户同名 `[mcp_servers.<name>]` 中与本次传输互斥的字段（stdio 注入遇到用户同名 `url`/`http_headers` 等，或 http 注入遇到用户同名 `args`/`env` 等，都会触发 `url is not supported for stdio` 之类的配置错误）。检测到冲突或本次重名时，驱动为该注入分配 `<name>_molten`、`<name>_molten_2`……的全新别名（避开 `CODEX_HOME/config.toml` 已有名字），`mcp_servers` 注入与门禁 `--allow-mcp-server` 白名单同步使用该实际别名。
  - **自动补齐 `--session-id`**：当服务 `args` 未含 `--session-id` 时自动追加 `--session-id <molten_session_id>`，保证 `molten mcp-stdio` 上报的会话标识与 `engine` 在 `attach_session_mcp` 中绑定的 molten 会话 ID 一致，不会错配窗口。
  - **免审批与长超时**：`default_tools_approval_mode="approve"` 使 Codex 调用回环 MCP 时不弹交互审批；`mcp_tool_timeout_sec`（默认 `3600` 秒）覆盖 Codex 默认 MCP 超时，保证下游客户端执行工具耗时较长时挂起中的 MCP 调用不会提前超时断开。`mcp_ready_wait_ms` 固定为 `0`（Codex 在 `prompt` 阶段才拉起 `mcp-stdio`，不在 `new_session` 阶段预连 MCP）。

```mermaid
sequenceDiagram
  autonumber
  participant C as Downstream Client
  participant E as molten TurnEngine
  participant X as codex exec Child
  participant S as molten mcp-stdio
  C->>E: Turn 1 (user prompt + tools)
  E->>X: spawn codex exec --json (stdin prompt)
  X-->>E: thread.started (persist thread_id in state.db)
  X->>S: MCP tools/call (function_call)
  S->>E: POST /internal/mcp (blocks on oneshot)
  E-->>C: tool_suspend (tool_calls, SSE ends)
  C->>E: Turn with tool result
  E->>S: answer_call wakes oneshot
  S-->>X: MCP tools/call response (same child alive)
  X-->>E: item.completed agent_message + turn.completed
  E-->>C: Final text and settled usage
```

### 有状态会话、`resume` 自愈、无竞态取消与热恢复

- **线程映射持久化（按 `slot_id` 隔离）**：`new_session` 生成新的 molten `session_id`（UUID），不在本地伪造上游状态；首次 `prompt` 收到 `thread.started` 事件时立即将 `molten_session_id -> codex_thread_id`（`external_id`）按当前槽位 `slot_id` 事务写入单一 SQLite WAL `state.db` 的 `driver_known_sessions` 表（不再生成独立 JSON 侧文件）。首轮中途挂起工具或 molten 进程重启后映射均已落盘，且多个 Codex 槽位间互不覆盖。
- **续轮与重放**：后续 `prompt` 检测到该会话已有 `thread_id` 时追加 `resume <codex_thread_id> --all`，仅发送规范化后的本轮增量文本。
- **`load_session` 与跨实例恢复**：`load_session(sid)` 要求 `driver_known_sessions` 中存在该 `sid` 的 `external_id` 映射，命中则恢复内存会话态并返回同一个 `session_id`；未命中返回 `DriverError::Rpc`。`TurnEngine` 在会话非 live 时先尝试 `load_session`，失败后自动回退 `new_session` 并基于 `BranchBook` 全量重放历史。
- **缺失 rollout 自愈**：续轮若上游报错包含 `no rollout found` / `rollout not found` / `thread not found` 等（Codex 本地 rollout 文件已被清理），驱动先调用 `forget_thread_id` 从 `state.db` 删除该映射，再返回非槽位故障的 `DriverError::Rpc`（满足 `is_session_rebuild_eligible`），由 `TurnEngine` 在首包前自动改用 `new_session` 全量重建一次，避免卡死在失效 thread 上。
- **关闭与无竞态取消语义**：`close_session` 只清理内存会话态与临时池引用，保留 `driver_known_sessions` 持久化映射以供后续恢复；`clean_saved_session` 同时删除持久化映射；`cancel` 与 `prompt` 通过统一 `CancelState` 互斥锁协同，无论在子进程拉起前还是拉起窗口内触发取消，均可靠标记取消并对子进程组发送 `SIGTERM -> 宽限 -> SIGKILL`，`prompt` 检测到本次调用被取消时返回 `Ok(PromptOutcome { stop_reason: Some("cancelled"), ... })`（对应 Codex `TurnStatus::Interrupted` 直接关闭进程、不发 `turn.completed`/`turn.failed` 的行为）。

### 模型、思考档位与 `usage` 对账

- **模型目录**：`codex.models`（默认 `gpt-6.3-astra`、`gpt-6.2-astra`、`gpt-6.2-sol`、`gpt-6.1-terra`、`gpt-6.1-sol`、`gpt-6-astra`、`gpt-6-sol`、`gpt-6-luna`）作为静态目录经 `list_models` 与 `molten status` 暴露；`/v1/models` 中归属 `codex` 后端的模型带展示字段 `owned_by = "openai"`（仅供展示、不参与路由判定）；裸模型名（如 `gpt-*`）靠第二阶段规范化模型名在各槽位目录中匹配归属，`codex/<model>`（或 `codex:<model>`）显式前缀则按槽位 `id` 直接定位该槽位。
- **模型与档位解析**：`resolve_model_and_effort` 对传入模型串依次处理：剥离 `<backend>/` 前缀取尾段；优先解析 `@<effort>`；若尾段不在 `codex.models` 精确列表内则用 `strip_effort_suffix` 拆出 `-(off|none|minimal|low|medium|high|xhigh|max)` 后缀作为档位，否则保留完整尾段作为 `-m` 模型 slug 并使用 `codex.effort`（默认 `"medium"`）。档位白名单归一化：`off` 或空字符串表示不传 `model_reasoning_effort`，`max` 归一为 `xhigh`，其他未知档位字符串一律忽略并回退默认（非法档位字符串若在驱动侧不清洗会导致 Codex 配置校验报错，故需在驱动侧归一化）。主链路注意：`TurnEngine::resolve_model_for_slot` 只在 `UpstreamKind::Dsh` 分支把 effort 后缀拼回 `m.id`（`engine.rs:246-251`），传给 Codex 驱动的 `sess.model_id` 已在路由阶段剥掉后缀（`codex.rs:725` 以 `&self.cfg.models, &self.cfg.effort` 调 `resolve_model_and_effort`），故 HTTP 主链路 Codex 推理档位最终由槽位配置 `[codex].effort`（默认 `"medium"`）决定，请求级 `-effort`/`@effort` 后缀不会透传到 Codex 驱动。
- **JSONL 事件口径**：
  - 仅消费 `item.completed`：`item.type = "agent_message"` 的正文追加到最终 `response`（同轮多条消息以 `\n\n` 连接）并以 `agent_message_chunk` 回调；`item.type = "reasoning"` 的文本以 `agent_thought_chunk` 回调。Codex 一手实现对 `AgentMessage` 与 `Reasoning` 仅在 `item.completed` 发出一次，不会与流式增量重复。
  - `item.completed` 内 `item.type = "error"` 是非致命条目警告（如模型元数据回退提示），直接忽略。
  - 顶层 `type = "error"` 来自上游 `ServerNotification::Error`（如 `Reconnecting... 2/5` 可恢复重连通知），仅记录为最近流错误而不立即判死；终局判失败的条件为收到 `turn.failed`、stdout 结束仍未见 `turn.completed`、或进程退出码非 0。
  - 错误分类：匹配到 `401` / 未登录（`Not logged in`）映射为 `UpstreamHttp { status: 401 }`，`403` 映射为 `403`，`429` / `rate limit` / `usage limit` / `quota` 映射为 `429`（触发 `is_rate_limit` 与首包前 `fallback_slots` 容灾），其余错误返回 `DriverError::Rpc`。
- **`usage` 换算与双账本口径**：Codex `turn.completed.usage` 中 `input_tokens` 已包含 `cached_input_tokens`，驱动换算为 molten 净输入口径：`input_tokens = input_tokens - cached_input_tokens`、`cached_read_tokens = cached_input_tokens`、`output_tokens = output_tokens`、`thought_tokens = reasoning_output_tokens`、`total_tokens = Some(原始 input_tokens + output_tokens)`，供上游真实用量账本使用；下发给下游客户端的 `usage.prompt_tokens` 由 `window_usage` 按客户端单窗估算给出（满足 C9 单窗口径），并按上游缓存比例投影 `cached_tokens`。
- **输出与多模态边界**：`codex exec --json` 按完成消息粒度输出（非逐 token 流式），下游流式请求收到的是按消息到达的 SSE chunk；Codex 内部与模型服务之间的传输协议对 `--json` 输出透明。当前驱动将输入中的 `PromptBlock::Image` 降级为文本占位 `[attached inline image: <mime_type>]`，`image_direct` 默认 `false`；非压缩旁路由 `TurnEngine` 通用旁路管线隔离处理。
- **额度查询**：`query_quota` 启动官方 `codex app-server` 子进程（独立进程组，30 秒超时，并发读取并截尾 stderr 防管道阻塞），经纯换行分隔的 stdio JSON-RPC 依次发送 `initialize`、`initialized` 通知与 `account/rateLimits/read`，跳过 `account/rateLimits/updated` 等通知帧并解析 `id` 对应响应；由 Codex 自行刷新登录令牌与账号头，驱动不读取 `auth.json`。`quota_windows` 将 `rateLimitsByLimitId`（缺失时回退单桶 `rateLimits`）的 `primary`/`secondary` 投影为 `codex5h`、`codexWeekly` 等扁平原语窗口（`used` 为 `usedPercent / 100` 的 0..1 小数，`resetsAt` epoch 秒原样保留为 `reset`），所有来源合并后窗口为空且存在读取错误时返回 `502`；双桶皆空但读取正常（无错误）时返回 `200` 与空对象 `{}`；部分来源读取失败但合并结果非空时仍返回 `200` 合并结果。

## 7. 单进程多后端并存、确定性路由与粘性容灾

当 `upstream = "acp"` 且 `[dsh] enabled = true`（或配置多条 `[[reasoning_slots]]`）时，`molten` 同时挂载多个隔离的 `BackendSlot`：

```mermaid
flowchart LR
  IN["Request: model + X-Session-Id"] --> P{"auto / default or Explicit {backend}/{model}?"}
  P -- "auto / default" --> PRIMARY["First resolvable BackendSlot (in slot order)"]
  P -- "<slot_id>/* or <slot_id>:* (e.g. claude-code/*, codex/*)" --> TARGET["Select named BackendSlot"]
  P -- "Bare model (strip -YYYYMMDD & effort suffix)" --> CAT{"Match backend model catalog / same-family"}
  CAT -- "Matched slot" --> B_HIT["Matched BackendSlot"]
  CAT -- "Unmatched in catalog" --> B_FALL["Refresh catalog / inline plane retry / gemini-api fallback if Gemini-routable and mounted / else 400"]
  PRIMARY & TARGET & B_HIT --> CHK{"Existing branch on healthy failover or other backend?"}
  CHK -- "Same backend or sticky healthy failover" --> CONT["continue (incremental turn)"]
  CHK -- "Explicit backend switch" --> SW["branch (why = backend-switch, full history replay)"]
```

1. **模型路由优先级**：
   - 占位名与显式前缀优先：`auto` / `default` 按 `self.backends` 槽位顺序解析首个可承接的槽位（而非固定唯一主槽位）；显式前缀匹配槽位 `id` 加 `/` 或 `:`（如 `<slot_id>/<model>`），其中 Claude Code 默认槽位 `id` 为 `claude-code`（应写 `claude-code/<model>` 而非 `claude/<model>`，后者落入第二阶段目录尾段匹配）、`codex` 默认槽位 `id` 为 `codex`，`acp`/`dsh` 取决于实际配置的槽位 `id`。
   - 规范化目录匹配次之：剥离 `-YYYYMMDD` 日期后缀与 `-(off|none|minimal|low|medium|high|xhigh|max)` 思考档位后缀，支持点号/连字符同家族透传（绝不做跨厂商档位猜测），在各 `BackendSlot` 已发现的模型表中查找归属后端。
   - 防误漏保护：若各后端目录均未命中，先重试内联平面后缀并在节流冷却允许时刷新模型目录后重解析；仍 `None` 时，仅当已挂载 `gemini-api` 且模型通过 `is_gemini_api_routable_model`（如 `gemini-*`、`gemini-api/` 前缀、`auto`/`default` 等）时才交由 `gemini-api` 兜底，其余非 Gemini 未知模型严格返回 `400`（`unknown model`），绝不透传至 `gemini-api`。
2. **跨后端平滑迁移与健康备槽粘性**：若当前会话主动从 `acp` 切换模型为 `deepseek-flash`，`TurnEngine` 会销毁旧 `acp` 分支句柄，在 `dsh` 槽位开启新会话并注入完整规范化历史（`why = "backend-switch"`）；若会话因主槽冷却或首包前故障已容灾至健康的 `fallback_slots` 备槽，即使主槽冷却到期，同会话后续轮次仍粘滞于健康备槽，不反复来回重灌历史。
3. **凭据缺失快速失败与冷却隔离**：若某后端缺少上游 API Key（如 `dsh` 未配置 `DEEPSEEK_API_KEY` 返回 `No API key` / `not authenticated`）或账号被上游 `401`/`403` 拒绝，`TurnEngine` 立即向客户端或前置网关返回 HTTP `424 Failed Dependency`（避免无意义重试等待），且 `state.db` 中的 `backend_cooldowns` 仅作用于故障后端槽位。

## 8. 扩展新 `ReasoningDriver`

1. 在 `crates/molten-core/src/config.rs` 的 `UpstreamKind` 与 `MoltenConfig` 中增加驱动枚举值、别名解析、配置结构体及 `validate` 校验。
2. 在 `crates/molten-drivers` 新建模块实现 `ReasoningDriver` trait：
   - 遵守工作区 `unsafe_code = "deny"`（仅 `molten-drivers` 内部 Unix 进程组信号模块 `proc_group` 受控封装 `setsid`/`kill`）。
   - 若需要跨重启保存上游会话/线程映射，统一写入 `StateDb::driver_known_sessions`（按 `slot_id` 隔离），禁止新增独立 JSON 侧文件。
   - 若支持 `features.multi_plane` 多执行面热改绑，优先实现 `session/load` / `session/resume` 重挂新 `mcpServers` 列表（不支持热加载的 CLI 驱动如 `claude-code` 由 `TurnEngine` 自动回退为规范化历史重放），并在驱动配置结构中接入 `default_planes` 与 `allowed_planes` 校验。
   - 若上游运行时具备原生宿主工具，必须实现默认开启的封锁策略（参数禁用、补丁禁用或 `PreToolUse` 钩子门禁）。
   - 根据上游 MCP 客户端是否在每次调用透传 `_meta`，正确设置 `uses_per_session_mcp_pool()`；实现无竞态的 `cancel` 路径与有界超时。
   - 准确上报能力快照（`image_direct`、`safe_shutdown`）与终局真实 token 用量（支撑 C6 与 C9）。
3. 在 `molten-server` 注册 `BackendSlot` 构造逻辑，并在 `molten-cli` 的 `doctor` 与 `status` 中加入二进制或凭据自检项。
4. 在 `crates/molten-cli/tests/driver_contracts.rs` 编写离线伪上游契约测试，覆盖会话创建、跨轮续接、流式增量、取消、`424`/`502` 错误映射及回环 MCP 工具挂起恢复，并在 `crates/molten-cli/tests/ci_guards.rs` 的 `DRIVER_SPECS` 与 `exhaustive_driver_probe` 登记驱动规范名、别名、文档、`doctor` 检查项与测试锚点。
5. 同步更新 [config.example.toml](../config.example.toml)、[config.example.json](../config.example.json)、[OPERATIONS.md](OPERATIONS.md)、[AGENTS.md](../AGENTS.md) 与本文；运行 `cargo test -p molten --test ci_guards` 与 `cargo test -p molten --test driver_contracts` 通过后提交。
