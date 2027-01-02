# 运维、配置与接口手册

本文汇总 `molten` 的 CLI 子命令、环境变量、启动安全校验、全量配置字段默认值、HTTP/SSE 接口结构、结构化日志字典以及多后端生产运维排障指南。架构设计见 [ARCHITECTURE.md](ARCHITECTURE.md)，协议细节见 [PROTOCOLS.md](PROTOCOLS.md)，上游驱动细节见 [DRIVERS.md](DRIVERS.md)。

## 1. CLI 子命令与环境变量

`molten` 编译为单一静态自举 Rust 二进制，运行时零 Node.js 或外部脚本依赖（除非用户显式配置以 `node` 启动外部 `dsh` CLI）。

```sh
# 一键初始化、拉起本机 Hub + 冷唤醒执行面并接入目标客户端（支持 --upstream 落盘）
molten up [--plane <id>] [--workspace <dir>] [--client <qoder|dsh|claude>] [--harness <qodercli|claude|dsh|custom>] [--upstream <acp|dsh|claude-code|gemini-api|codex>] [--idle-timeout-secs <secs>]

# 将目标控制客户端一键接入统一单总线 molten mcp（零 401 首次密钥引导；--mcp-only 仅挂载 MCP 不改模型提供商；claude 写入 ~/.claude.json + ~/.claude/settings.json env）
molten connect <qoder|dsh|claude> [--hub <url>] [--key <key>] [--ssh-key <path>] [--plane <id>] [--session <sid>] [--workspace <dir>] [--client-dir <dir>] [--mcp-only] [--config <path>] [--dir <dir>]

# 启动 HTTP/SSE 网关服务（默认子命令）
molten [serve] [--config <path>] [--dir <dir>] [--host <host>] [--port <port>]

# 查看服务运行态、已加载后端、归档统计与活跃 BranchBook 分支对账
molten status [--config <path>] [--dir <dir>] [--json]

# 管理本机受信任 SSH 公钥（authorized_keys）及经 HTTP(S) 完成非本地 SSH 登录与身份检查
molten auth add-key [<pubkey-path-or-line>] [--label <name>] [--config <path>] [--dir <dir>] [--json]
molten auth list-keys [--config <path>] [--dir <dir>] [--json]
molten auth remove-key <fingerprint-or-label> [--config <path>] [--dir <dir>] [--json]
molten auth login [--hub <url>] [--ssh-key <path>] [--config <path>] [--dir <dir>] [--json]
molten auth whoami [--hub <url>] [--ssh-key <path>] [--key <key>] [--config <path>] [--dir <dir>] [--json]

# 统一单总线 stdio JSON-RPC 2.0 桥（转发至鉴权 POST /v1/mcp，可选绑定 --plane / --session，非本地 --hub 自动 SSH 鉴权）
molten mcp [--hub <url>] [--plane <id>] [--session <sid>] [--workspace <dir>] [--client-scope <id>] [--key <key>] [--ssh-key <path>] [--timeout-ms <ms>] [--config <path>] [--dir <dir>]

# 将本地 stdio/HTTP MCP 服务或按需冷唤醒的本地编码 CLI（--harness）发布为标准 HTTP(S) MCP 端点（非本地强制 SSH 公钥鉴权）
molten mcp-serve [--host <host>] [--port <port>] [--path <path>] (--mcp-stdio <cmd...> | --mcp-url <url> | --harness <qodercli|claude|dsh|custom> [--harness-cmd <cmd...>] [--workspace <dir>] [--idle-timeout-secs <secs>]) [--key <key>] [--authorized-keys <path>] [--require-ssh-auth] [--config <path>] [--dir <dir>]

# 查询/管理统一会话、工作区路由与执行面状态（传入非本地 --hub 时自动走 SSH 公钥鉴权）
molten state [--hub <url>] [--key <key>] [--ssh-key <path>] [--json]
molten session <list|show|context|activate|bind|unbind|delete> ... [--hub <url>] [--ssh-key <path>] [--json]
molten workspace <list|bind|unbind> ... [--hub <url>] [--ssh-key <path>] [--json]
molten plane list [--hub <url>] [--ssh-key <path>] [--json]

# 生成高熵网关密钥（molten_<hex>）或写入上游 API Key（未传 --key 时从 stdin 读取）
molten set-key [--config <path>] [--dir <dir>] [--generate-gateway-key] [--key <value>]

# 离线自检配置文件、状态目录权限、SSH 鉴权就绪度（含磁盘 authorized_keys）、主/副后端可执行文件与钩子写盘能力
molten doctor [--config <path>] [--dir <dir>] [--json]

# 以本地冷唤醒编码 CLI 暴露行分隔 stdio JSON-RPC 2.0 MCP（缓存工具目录至 harness-catalog/，空闲超时自动回收至 0 进程）
molten mcp-harness [--harness <qodercli|claude|dsh|custom>] [--harness-cmd <cmd...>] [--workspace <dir>] [--idle-timeout-secs <secs>] [--dir <dir>]

# 内网/容器零密钥主机出站向第四端中枢注册执行面，纯桥接标准 MCP 或按需冷唤醒本地编码 CLI（非本地 --hub 自动 SSH 鉴权）
molten plane-worker --hub <url> --plane <id> (--mcp-stdio <cmd...> | --mcp-url <url> | --harness <qodercli|claude|dsh|custom> [--harness-cmd <cmd...>] [--workspace <dir>] [--idle-timeout-secs <secs>]) [--key <key>] [--ssh-key <path>] [--worker-id <id>] [--config <path>] [--dir <dir>]

# 算力主机出站向第四端中枢注册有状态推理槽位（非本地 --hub 自动 SSH 鉴权）
molten reasoning-worker --hub <url> --slot <id> [--kind <acp|dsh|claude-code|codex>] [--key <key>] [--ssh-key <path>] [--worker-id <id>] [--config <path>] [--dir <dir>]
```

兼容入口提示：新接入一律使用统一单总线 `molten mcp`（与 `molten connect` 自动写入项一致）；旧脚本调用的历史兼容子命令均已内部转发至统一鉴权 `/v1/mcp` 总线。

内部自举子命令（由 `molten` 主进程按需派生，运维无需手动执行）：
- `molten mcp-stdio <bridge_url> <token> [log_path] [--session-id <sid>] [--timeout-ms <ms>]`：启动回环 MCP stdio JSON-RPC 2.0 服务（`local_mcp` 或只读 `local_mcp_ro`）。
- `molten hook-gate [--url <internal_hook_url>]`：作为上游 `PreToolUse` 钩子进程读取工具调用并回连 `POST /internal/hook` 执行封锁裁决。

环境变量：

| 变量名 | 兼容别名 | 默认值 | 说明 |
|---|---|---|---|
| `MOLTEN_DIR` | `BRIDGE_DIR` | `~/.config/molten` | 状态目录（存放配置、`state.db`、`vault.key`、`authorized_keys`、外置块、溢写文件、补丁与日志） |
| `MOLTEN_CONFIG` | `BRIDGE_CONFIG` | 自动发现 | 显式配置文件路径；缺省按 `<state-dir>/config.toml` -> `<state-dir>/config.json` 顺序查找 |
| `MOLTEN_LOG` | `BRIDGE_LOG` | 未生效 | 历史预留变量，当前不生效；主进程结构化请求日志固定写入 `<state-dir>/requests.jsonl` |
| `MOLTEN_TRACE_DIR` | `BRIDGE_TRACE_DIR` | `<state-dir>/traces` | 设置为非空路径时启用三阶段 trace 快照落盘 |
| `GEMINI_API_KEY` | - | 无 | `gemini-api` 驱动默认读取的 API Key 环境变量（可经 `gemini_api.api_key_env` 自定义） |
| `CODEX_HOME` | - | `~/.codex` | `codex` 驱动查找 `auth.json` 登录态与 `models_cache.json` 的目录（优先级低于 `codex.codex_home`） |
| `MOLTEN_FEATURE_MULTI_PLANE` | - | `true` | 覆盖 `features.multi_plane`（设为 `0/false/no/off` 时 `/v1/models` 不再展开 `{model}@{plane}` 变体；不改变北向 `local_mcp`/`local_mcp_ro` 服务名，也不隐藏或禁用 17 项控制工具） |
| `MOLTEN_FEATURE_SYSCALL_INTERCEPTORS` | - | `true` | 覆盖 `features.syscall_interceptors`（设为 `0/false/no/off` 可关闭跨执行面单源 `InterceptorChain` 双向钩子） |
| `MOLTEN_FEATURE_VAULT_REDACTION` | - | `true` | 覆盖 `features.vault_redaction`（设为 `0/false/no/off` 时关闭 AEAD `$MOLTEN_VAULT_<16-hex>` 自动盲化/还原管线与默认 vault store 创建；3 个 `molten_vault_*` 工具仍照常出现在 `tools/list` 并可调用，在无默认 vault store 时按运行时 fallback 行为工作） |
| `MOLTEN_FEATURE_DISTRIBUTED_FABRIC` | - | `true` | 覆盖 `features.distributed_fabric`（设为 `0/false/no/off` 可关闭 `/v1/fabric/*` 四端执行面与推理面双向互联端点） |
| `MOLTEN_REQUIRE_SSH_AUTH` | - | `false` | 覆盖 `auth.require_ssh_auth`（`1/true/yes/on` 即使本机回环也强制要求 SSH 公钥认证，适合前置 HTTPS 反向代理） |
| `MOLTEN_SSH_KEY` | - | 自动发现 | 覆盖 `auth.ssh_key`（指定非本地客户端签名使用的 SSH 私钥或 `.pub` 路径；缺省自动发现 `ssh-agent` 与 `~/.ssh/id_ed25519` / `id_ecdsa` / `id_rsa`） |
| `MOLTEN_AUTHORIZED_KEYS` | - | `<state-dir>/authorized_keys` | 覆盖 `auth.authorized_keys_file`（服务端受信任 SSH 公钥列表文件路径） |

## 2. 配置参考

配置文件同时支持 TOML 与 JSON 格式，所有字段均通过 serde alias 同时接受 `snake_case` 与 `camelCase`。完整示例模板见仓库根目录 [config.example.toml](../config.example.toml) 与 [config.example.json](../config.example.json)。

### 启动 Fail-Closed 校验

服务启动与 `molten doctor` 均调用 `validate_with_state_dir(Some(&state_dir))` 执行 fail-closed 校验；完整启动链路中的拒启/阻断点分布在三个阶段（满足任一条件即失败，并非全部位于 `validate_with_state_dir` 内部）：
- `key` 去除首尾空白后为空字符串，且 `[auth]` 中未配置 `authorized_keys` / `authorized_keys_file` 且磁盘 `<state-dir>/authorized_keys` 不存在有效公钥（若已通过 `molten auth add-key` 写入 `<state-dir>/authorized_keys`，允许仅靠 SSH 公钥启动）（在 `validate_with_state_dir` 中检查）。
- `host` 绑定在非回环地址（非 `localhost`、`127.x.x.x`、`::1`）且 `key` 仍为示例占位值 `"CHANGE_ME"` 且未配置任何有效 SSH 公钥（仅绑定回环地址时允许 `"CHANGE_ME"` 并输出启动告警；非回环暴露时运行时还会强制要求 SSH 公钥认证，静态 `key` 一律拒绝）（在 `validate_with_state_dir` 中检查）。
- `acp` 驱动启用 `mcp_only = true` 时，`<state-dir>/workspace/.agents/hooks.json` 写入或权限设置失败（发生在驱动实例化阶段，非 `validate_with_state_dir` 内部）。
- `dsh` 驱动作为主后端或启用 `[dsh] enabled = true` 且 `mcp_only = true` 时，`<state-dir>/dsh-molten.patch.yml` 或 `<state-dir>/workspace/hooks.json` 写入失败（发生在驱动实例化阶段，非 `validate_with_state_dir` 内部）。
- 跨表引用完整性（在配置解析 `parse_str` 阶段校验，非 `validate_with_state_dir`）：`plane_endpoints`、`execution_planes`、`reasoning_slots` 或 `fallback_slots` 违反跨表引用完整性（如 `plane_id` 非法或未在已声明的 `execution_planes` 中定义、`reasoning_slots` ID 重复、`remote-peer` 缺少合法的 `http(s)://` `peer_url`、`fallback_slots` 自引用或指向不存在的槽位、`default_plane`/`workspace_planes` 引用未声明平面）。注意 `allowed_planes`/`default_planes` 仅做 `check_plane_id` 格式正则校验，**不检查引用的平面是否已声明**，格式合法即通过。

显式配置 `reasoning_slots` 时，本地（`local`）槽位的子进程就绪检查（`ensure_ready`）按槽位角色区分处理：首个槽位（主槽位）就绪失败仍会拒绝启动，错误消息附带槽位 `id`、`kind` 与 ACP 子进程退出状态/已排干的 stderr 尾部；非主槽位就绪失败不会阻断服务启动，而是将该槽位标记为 60 秒冷却（`/health` 中 `backends[*].cooling` 为 `true`，路由该槽位且无可用备用时的 429 冷却原因为 `startup_not_ready`），并在服务端 stderr 输出包含槽位 `id` 与详细原因的 `warning`。冷却期间路由与模型列表刷新会跳过该槽位（配置了 `fallback_slots` 的请求自动走备用槽位），冷却到期后下一次请求自动重试恢复。

### 顶层配置字段

| 字段 | 默认值 | 说明 |
|---|---|---|
| `host` | `"127.0.0.1"` | HTTP 监听地址（非回环地址自动启用强制 SSH 公钥认证） |
| `port` | `8318` | HTTP 监听端口（与本机其他桥接器并存时可改为如 `8319`） |
| `key` | `"CHANGE_ME"` | 本机回环默认静态鉴权密钥（推荐通过 `molten set-key --generate-gateway-key` 或 `molten connect` 自动生成高熵 `molten_*` 密钥；非本地访问一律拒用静态 `key` 并强制 SSH 公钥认证） |
| `min_interval_ms` | `500` | 上游请求出站最小间隔（ms） |
| `jitter_ms` | `250` | 出站间隔随机抖动上限（ms） |
| `queue_timeout_ms` | `30000` | 并发节流队列最大等待超时（ms） |
| `abort_wait_ms` | `10000` | 同会话前序断连请求释放门禁的最大等待超时（ms） |
| `shutdown_drain_ms` | `10000` | 收到 `SIGTERM` 后等待在途推理轮次到达安全点（结束或工具挂起）的上限（ms）；`0` 表示不等待。需小于 launchd `ExitTimeOut`（默认 20s） |
| `max_inbound_bytes` | `268435456`（256 MiB） | 入站 HTTP JSON 请求体字节上限（超限返 `413`） |
| `max_body_bytes` | `4194304`（4 MiB） | `gemini-api` 出站请求体裁剪上限 |
| `max_contents` | `200` | `gemini-api` 最大保留历史消息条数 |
| `max_latest_images` | `4` | 单轮保留最新图片数量上限 |
| `max_image_bytes` | `8388608`（8 MiB） | 单张图片字节上限 |
| `max_turn_media_bytes` | `12582912`（12 MiB） | 单轮媒体总字节上限 |
| `upstream`（alias `driver`） | `"acp"` | 默认主推理驱动：`acp`（`agy`）、`dsh`（`deepseek-harness` / `deepseek`）、`claude-code`（`claude`）、`gemini-api`（`apikey` / `gemini`）、`codex`（`openai-codex` / `codex-cli`）；配置非空 `reasoning_slots` 时由槽位表优先接管 |
| `capabilities` | `null` | 顶层能力覆写（`image_direct`、`safe_shutdown`），优先级低于各驱动段内的 `capabilities` |
| `auth` | 默认见下节 | GitHub 风格 SSH 公钥认证配置段（`require_ssh_auth`、`authorized_keys_file`、`authorized_keys`、`ssh_key`、`token_ttl_secs`） |
| `features` | 全 `true` | 特性开关段：`multi_plane`、`syscall_interceptors`、`vault_redaction`、`distributed_fabric` 默认全开（`true`），可按需显式关闭单项 |
| `default_plane` | `null` | 全局默认执行面 ID（如 `"local"`；路由优先级：请求头覆盖 -> 会话显式绑定 -> `workspace_planes` 最长目录前缀 -> `default_plane` -> 控制端回退） |
| `workspace_planes` | `{}` | 静态工作区目录前缀到执行面 ID 的映射表（持久化于 `state.db` `workspace_planes` 表，可通过 `molten workspace bind/unbind` 动态增删） |
| `execution_planes` | `[]` | 静态执行面模板列表（支持 `[[execution_planes]]` 数组或 `{ <id> = { ... } }` 映射表；含 `id`、`description`、`params`、`inject_plane_key`；声明了 `additionalProperties: false` 且未列 `_molten_plane` 的严格工具 Schema 会自动省略 `_molten_plane` 注入）；各驱动段与 `reasoning_slots` 中保留的 `default_planes` / `allowed_planes` 字段当前仅做平面 ID 语法校验，实际路由以上述优先级为准 |
| `plane_endpoints` | `[]` | 执行面直连远程标准 HTTP(S) MCP 绑定列表（`[[plane_endpoints]]`：`plane_id`、`mcp_url`、可选 `ssh_key`、`ssh_auth`、`auth_env` 或 `token`；非本地 `mcp_url` 未显式配静态 `token`/`auth_env` 时自动启用 SSH 公钥认证，且兼容标准 JSON 与 SSE 响应），与 `ExecutionPlaneSpec.params` 物理隔离以防传输层 URL 注入工具参数 |
| `reasoning_slots` | `[]` | 四端分布式推理槽位列表（`[[reasoning_slots]]`：`id`、`mode` 为 `local` / `remote-peer` / `registered-peer`、`kind`、`peer_url`、`ssh_key`、`peer_key` / `peer_key_env`、`models`、`fallback_slots`、`default_planes`、`allowed_planes`；非本地 `peer_url` 自动走 SSH 公钥认证）；当全部槽位均为远端/注册节点时，`molten` 可作为零本地 CLI 依赖的纯第四端中枢运行 |

### `[acp]` 段（alias `[agy]`）

| 字段 | 默认值 | 说明 |
|---|---|---|
| `bin` | `"agy"` | ACP 可执行文件路径或命令名 |
| `subcommand` | `null` | `agy` profile 默认 `"acp"`，`generic` profile 默认无子命令 |
| `profile` | `null` | 自动按 `upstream` / `bin` 推断 `"agy"` 或 `"generic"` |
| `args` | `["--dangerously-skip-permissions"]` | 传给 ACP 子进程的附加参数 |
| `cwd` | `null` | 子进程工作目录（`mcp_only = true` 时强制切换到 `<state-dir>/workspace`） |
| `effort` | `"high"` | 默认思考档位 |
| `ephemeral_effort` | `null` | 非压缩旁路请求可选降档档位（如 `"low"`） |
| `ephemeral_model` | `null` | 非压缩旁路请求可选指定模型 |
| `mcp_only` | `true` | 是否挂载 `PreToolUse` `molten hook-gate` 封锁原生工具 |
| `max_live_mcp_sessions` | `16` | 同时保活带 `local_mcp` 子进程的会话数上限（超限按 LRU 淘汰闲置会话） |
| `mcp_ready_wait_ms` | `null` | `mcp_only = true` 时默认 `3000` ms，否则 `0` |
| `mcp_ready_retries` | `1` | MCP `tools/list` 就绪握手超时重试次数 |
| `mcp_notify_timeout_ms` | `5000` | 控制面变更 `POST /notify` 超时（ms） |
| `mcp_tool_window_ms` | `null` | 并行工具调用聚合窗固定值（缺省采用自适应 `50ms` 上限 / `25ms` 静默窗） |
| `interrupt_cancel_ms` | `1500` | `tool_interrupt` 等待在途工具收尾后发 `cancel` 的宽限时长（ms） |
| `compaction_max_block_reads` | `8` | 只读压缩 MCP 单次允许分页读取的 `cb-*` 块上限 |
| `sweep_every_minutes` | `60` | 后台定期归档与临时文件清理周期（分钟） |
| `archive_after_days` | `30` | `BranchBook` 空闲分支迁入 `state.db` 的 `session_archives` 表的天数阈值 |
| `spill_retention_hours` | `24` | `spill/` 溢写文件保留时长（小时） |
| `spill_max_files` | `500` | `spill/` 最大文件数 |
| `spill_max_bytes` | `67108864`（64 MiB） | `spill/` 最大总字节数 |
| `context_orphan_hours` | `1` | 无活跃分支引用的孤儿 `context/` 目录清理时长（小时） |
| `context_max_dirs` | `200` | 冷 `context/` 目录保留数量上限 |
| `context_max_bytes` | `67108864`（64 MiB） | 冷 `context/` 目录总字节上限 |
| `tmp_retention_minutes` | `60` | 异常中断残留 `.tmp` 文件回收时长（分钟） |
| `task_retention_days` | `7` | `state.db`（`tasks` 表）任务台账保留天数 |
| `task_max_entries` | `500` | `state.db`（`tasks` 表）最大记录条数 |
| `mcp_log_max_bytes` | `5242880`（5 MiB） | `mcp.log` 单文件轮转阈值 |
| `mcp_log_keep` | `3` | `mcp.log` 历史轮转保留份数 |
| `probe_on_start` | `false` | 启动时是否主动探测上游能力 |
| `probe_timeout_ms` | `null` | 启动能力探测超时（ms） |
| `probe_image_timeout_ms` | `null` | 图片直通能力探测超时（ms） |
| `capabilities` | `null` | 针对 `acp` 后端的能力覆写（`image_direct`、`safe_shutdown`） |
| `trace` / `trace_dir` | `null` | 三阶段 trace 配置（`enabled`、`dir`、`redact` 默认 `false`、`max_entries` 默认 `200`） |

### `[dsh]` 段（alias `[deepseek_harness]`）

| 字段 | 默认值 | 说明 |
|---|---|---|
| `enabled` | `false` | 当顶层 `upstream != "dsh"` 时，设为 `true` 启用单进程双后端并存（挂载 `dsh` 为副后端） |
| `bin` | `"dsh"` | `dsh` 可执行文件路径（或使用脚本模式时的 `node` 路径） |
| `entry_script`（alias `script`） | `null` | 可选：`@deepseek-ai/dsh/lib/bin.js` 路径，作为首参数置于 `--profile` 之前 |
| `dsh_profile` | `"acp"` | 传给 `--profile` 的 profile 名称 |
| `args` | `[]` | 附加 CLI 参数 |
| `env` | `{}` | 注入 `dsh` 子进程的环境变量键值表（如透传自定义凭据环境变量） |
| `cwd` | `null` | 子进程工作目录（`mcp_only = true` 时由 `<state-dir>/workspace` 接管） |
| `home` | `null` | 可选：覆盖子进程 `DSH_HOME` 目录 |
| `effort` | `"high"` | 默认思考档位（`off`、`low`、`high`、`max`） |
| `ephemeral_effort` | `null` | 预留字段（非压缩旁路降档统一读取 `[acp].ephemeral_effort`，当前运行时不消费本项） |
| `ephemeral_model` | `null` | 预留字段（非压缩旁路指定模型统一读取 `[acp].ephemeral_model`，当前运行时不消费本项） |
| `provider` | `"deepseek-official"` | 写入 `dsh-molten.patch.yml` 的默认上游提供方 |
| `default_model` | `"deepseek-flash"` | 写入 `dsh-molten.patch.yml` 的默认模型 |
| `models` | `["deepseek-flash", "deepseek-v4-pro"]` | 静态种子模型清单（在首次会话返回动态 `configOptions` 前提供基础目录，并做去重合并） |
| `exclude_providers` | `["magpie"]` | 从 `configOptions` 暴露模型中剔除的提供方前缀族（同时匹配 `<p>`、`<p>-*`、`<p>_*`，并内置剔除 `molten/*` 自环模型） |
| `mcp_only` | `true` | 是否自动生成 `dsh-molten.patch.yml` 禁用 15 个内置插件（14 个 `tool-*` 插件加 `mcp-resources`）并写入 `workspace/hooks.json` |
| `mcp_ready_wait_ms` | `null` | `mcp_only = true` 时默认 `3000` ms，否则 `0` |
| `mcp_ready_retries` | `1` | MCP 就绪握手超时重试次数 |
| `probe_on_start` | `false` | 预留字段（启动能力探测统一由 `[acp].probe_on_start` 控制，当前运行时不读取本项） |
| `capabilities` | `null` | 针对 `dsh` 后端的独立能力覆写 |

凭据解析口径：

- **API Key 路由**：默认 `provider = "deepseek-official"`，`dsh` 按自身规则从继承环境（如 `DEEPSEEK_API_KEY`）、`$DSH_HOME/.credentials.yaml` 与 `.env` 解析官方 API Key。
- **桌面端账号路由**：若本机 `dsh` 桌面端已登录 DeepSeek Account，可将 `home` 指向该桌面端使用的 `DSH_HOME` 并设置 `provider = "deepseek-account"`、`default_model = "deepseek-flash"`，直接复用桌面端已存储的账号凭据，无需配置 `DEEPSEEK_API_KEY`；`profiles/acp` 不存在时会按 `dsh` 内置模板自动初始化。

### `[claude]` 段（alias `[claude_code]`）

| 字段 | 默认值 | 说明 |
|---|---|---|
| `bin` | `"claude"` | Claude Code CLI 可执行文件路径 |
| `args` | `[]` | 附加 CLI 参数 |
| `cwd` | `null` | 子进程工作目录 |
| `effort` | `"high"` | 预留字段（当前 Claude Code CLI 驱动不传递推理档位参数） |
| `ephemeral_model` | `"claude-haiku-4-5"` | 预留字段（非压缩旁路模型统一由 `[acp].ephemeral_model` 控制，当前运行时不读取本项） |
| `strict_mcp` | `true` | 是否强制传入 `--strict-mcp-config` |
| `disable_native_tools` | `true` | 是否强制传入 `--tools ""` 封锁原生工具 |
| `permission_mode` | `"bypassPermissions"` | 无头运行权限模式 |
| `models` | `["claude-sonnet-4-6", "claude-opus-4-7", "claude-haiku-4-5"]` | 暴露的模型清单 |

### `[gemini_api]` 段（alias `[geminiApi]`）

| 字段 | 默认值 | 说明 |
|---|---|---|
| `api_base` | `"https://generativelanguage.googleapis.com/v1beta"` | Google Generative Language API 基地址 |
| `api_key_env` | `"GEMINI_API_KEY"` | 读取 API Key 的环境变量名 |
| `timeout_ms` | `300000` | 单次 HTTP/SSE 请求超时（ms） |

### `[codex]` 段（alias `[codex_cli]`）

前提：本机已安装 Codex CLI（`npm install -g @openai/codex`）并执行 `codex login` 完成 ChatGPT 订阅登录。`molten doctor` 中的 `upstream_codex` 自检项验证 `codex.bin` 可在 `PATH` 中找到且目标 `CODEX_HOME` 下存在 `auth.json`（不读取文件内容）。

| 字段 | 默认值 | 说明 |
|---|---|---|
| `bin` | `"codex"` | Codex CLI 可执行文件路径或命令名 |
| `args` | `[]` | 附加 CLI 参数（插入于 `exec --skip-git-repo-check --json` 与内置 `-c` 覆盖之间） |
| `cwd` | `null` | 子进程工作目录（默认 `<state-dir>/workspace`；因固定传入 `--skip-git-repo-check`，非 git 目录亦可运行） |
| `env` | `{}` | 额外注入 `codex exec` 子进程的环境变量键值表（在继承环境之后合并） |
| `codex_home` | `null` | 显式指定子进程 `CODEX_HOME`（默认沿用环境变量 `CODEX_HOME` 或 `~/.codex`，复用 `auth.json` 登录态、本地 `config.toml`、`memory`/`memories` 与 `notify` 配置） |
| `effort` | `"medium"` | 默认思考档位（`none`、`minimal`、`low`、`medium`、`high`、`xhigh`；`off` 表示不传档位覆盖） |
| `strict_mcp` | `true` | 除对应槽位 `mcp_only` 标记外，同时控制 Codex MCP 隔离：`true` 时在 `-c` 中禁用 `CODEX_HOME/config.toml` 顶层非注入 MCP server 并让门禁只放行回环 server；`false` 时保留用户 MCP（门禁放行所有 `mcp__*`） |
| `disable_native_tools` | `true` | 是否注入 29 项原生工具/沙箱/联网 `-c` 封锁覆盖与预置 `trusted_hash` 的 `PreToolUse` 门禁 hook（保留本地 `config.toml` 加载，不用 `--ignore-user-config`/`--strict-config`；详见 [DRIVERS.md](DRIVERS.md)） |
| `mcp_tool_timeout_sec` | `3600` | 注入 `mcp_servers.<name>.tool_timeout_sec` 的秒数（须覆盖下游客户端执行工具的最大耗时，避免 Codex 侧提前中断挂起调用） |
| `models` | `["gpt-6.3-astra", "gpt-6.2-astra", "gpt-6.2-sol", "gpt-6.1-terra", "gpt-6.1-sol", "gpt-6-astra", "gpt-6-sol", "gpt-6-luna"]` | 暴露给 `/v1/models` 与路由匹配的模型清单 |
| `capabilities` | `null` | 针对 `codex` 后端的能力覆写（`image_direct` 默认 `false`、`safe_shutdown` 默认 `true`） |
| `default_planes` / `allowed_planes` | `null` | 预留字段（仅做平面 ID 语法校验，当前不参与运行时路由拦截） |

与 `acp` 或 `dsh` 并存或挂入分布式槽位的示例（`reasoning_slots` 中 `mode = "local"`、`kind = "codex"` 同样受支持；远端推理节点可用 `molten reasoning-worker --kind codex` 出站注册）：

```toml
upstream = "codex"

[codex]
effort = "high"
models = ["gpt-6.3-astra", "gpt-6.2-sol"]

# 或作为独立本地槽位加入 reasoning_slots（非空 reasoning_slots 优先于顶层 upstream）：
# [[reasoning_slots]]
# id = "codex_local"
# mode = "local"
# kind = "codex"
# models = ["gpt-6.3-astra"]
```

### `[auth]` 段

`molten` 与 `molten mcp-serve` 共用统一的 GitHub 风格 SSH 公钥认证边界：服务端全程采用纯 Rust `ssh-key` 进程内 SSHSIG 验签（`namespace = "molten"`），客户端未加密 Ed25519/ECDSA/RSA 私钥同样进程内直接签名（仅硬件 `sk-*`、加密私钥或 `ssh-agent` 签名时回退系统 `ssh-keygen -Y sign`），无需 SSH 隧道。本机回环（`127.0.0.1` / `::1` / `localhost` 且未设 `require_ssh_auth = true`）接受本地 `key` 或 SSH 签发的 `Bearer` 令牌；一旦监听非回环地址、开启 `require_ssh_auth = true`、对端 IP 非回环或请求携带非回环 `X-Forwarded-For` / `Forwarded` / `X-Real-IP` 代理头，静态 `key` 一律拒绝（`401`），强制要求已登记的 SSH 公钥认证。

| 字段 | 默认值 | 说明 |
|---|---|---|
| `require_ssh_auth` | `false` | 设为 `true` 时即使本机回环访问也强制要求 SSH 公钥认证（可由 `MOLTEN_REQUIRE_SSH_AUTH` 覆盖） |
| `authorized_keys_file` | `<state-dir>/authorized_keys` | 服务端受信任 SSH 公钥列表文件路径（可由 `MOLTEN_AUTHORIZED_KEYS` 覆盖；通过 `molten auth add-key/list-keys/remove-key` 管理） |
| `authorized_keys` | `[]` | 可选：内联写入配置的 OpenSSH 公钥行列表（与 `authorized_keys_file` 合并去重） |
| `ssh_key` | `null` | 可选：作为客户端连向非本地 Hub/MCP/推理节点时使用的 SSH 私钥或 `.pub` 路径（可由 `MOLTEN_SSH_KEY` 或 `--ssh-key` 覆盖；缺省自动发现 `ssh-agent` 与 `~/.ssh/id_ed25519` / `id_ecdsa` / `id_rsa`） |
| `token_ttl_secs` | `0` | SSH 验签后签发的标准 `Bearer molten_ssh_<hex>` 令牌有效期（秒）；默认 `0` 表示只要对应公钥仍留在 `authorized_keys` 中即持久有效（持久化存储于 `state.db` `ssh_issued_tokens` / `ssh_client_tokens` 表，执行 `molten auth remove-key` 立即吊销；设为正整数则按 TTL 到期并自动续期） |

## 3. HTTP/SSE 端点与响应结构

除下方特别注明者外，所有 `/v1/*` 鉴权端点均遵循统一访问边界：**本机回环接受本地 `key` 或 SSH 签发的 `Bearer` 令牌；非本地访问一律强制要求 SSH 公钥换取的 `Bearer` 令牌**。

| 端点 | 访问边界 | 说明 |
|---|---|---|
| `POST /v1/auth/ssh/challenge` | 公开挑战 | 签发一次性 SSH 认证 nonce（`namespace = "molten"`，默认 60 秒过期） |
| `POST /v1/auth/ssh/verify` | 公开验签 | 纯 Rust `ssh-key` 校验 SSHSIG 签名并签发 `Bearer molten_ssh_<hex>` 令牌（写入 `state.db` `ssh_issued_tokens`） |
| `GET /v1/auth/whoami` | 统一鉴权边界 | 返回当前认证模式（`ssh` / `local-key`）、公钥指纹、标签与令牌过期时间 |
| `POST /v1/chat/completions`（`/chat/completions`） | 统一鉴权边界（`Bearer`） | OpenAI Chat Completions（流式与非流式；支持 `x-molten-session-id` 零前缀热接管，响应头恒带 `x-molten-session-id` 与 `x-molten-backend-slot`） |
| `POST /v1/responses`（`/responses`） | 统一鉴权边界（`Bearer`） | OpenAI Responses API（同上返回 `x-molten-session-id` 与 `x-molten-backend-slot`） |
| `POST /v1/messages`（`/messages`） | 统一鉴权边界（`x-api-key` 或 `Bearer`） | Anthropic Messages API（支持跨 OpenAI <-> Anthropic 方言零前缀热接管同一会话） |
| `POST /v1/messages/count_tokens` | 统一鉴权边界（`x-api-key` 或 `Bearer`） | Anthropic Token 估算接口 |
| `POST /s/:session_id/v1/{chat/completions,responses,messages}`（及无 `/v1` 短路径） | 统一鉴权边界 | 免自定义请求头的 URL 路径热会话接管（支持 `latest` 或会话 UUID 前缀，等效于 `x-molten-session-id`） |
| `POST /p/:plane_id/v1/{chat/completions,responses,messages}` & `GET /p/:plane_id/v1/models` | 统一鉴权边界 | 执行面直绑推理路由：自动启用该执行面的分离目录工具路由（工作区目录工具派往 `:plane_id`，客户端专属交互 UI 工具自动回落控制端） |
| `POST /v1/mcp`（兼容别名 `/v1/mcp/control` 与 `/v1/planes/{id}/mcp`） | 统一鉴权边界（`Bearer` 或 `x-api-key`） | 统一单总线 MCP JSON-RPC 2.0 端点（供 `molten mcp` 接入；全进程共享同一鉴权、AEAD `$MOLTEN_VAULT` 与单源拦截器；纯本地模式不暴露占位工作区工具；冷远端平面 `tools/list` 按需异步刷新目录） |
| `GET /v1/models`（`/models`） | 统一鉴权边界 | 聚合基础模型清单（`owned_by` 按模型/后端标记 `google`、`deepseek`、`anthropic` 或 `openai`） |
| `GET /v1/quota` | 统一鉴权边界 | 自适应聚合全部已挂载后端槽位的订阅额度窗口（`used` 为 0..1 小数比例）；`?backend=<slot>` 精确选定槽位、`?model=<model>` 按推理路由解析槽位并在响应头 `x-molten-models` 返回该槽位模型 id 列表；单后端查询失败不拖垮其它后端，全部失败返回 `502`，无匹配槽位或无状态 `gemini-api` 模式返回 `404` |
| `GET /v1/state`、`/v1/sessions*`、`GET /v1/planes`、`/v1/workspaces` | 统一鉴权边界 | 统一控制面 REST API：全局状态总览、会话列表/详情/转录/上下文分页/归属校验的 `spill-*` 读取（跨会话 `404`）/执行面改绑/删除，以及工作区与执行面映射管理 |
| `POST /v1/fabric/planes/{register,unregister,poll,result}` | 统一鉴权边界（`Bearer` 或 `x-api-key`） | 执行面 `molten plane-worker` 出站注册、注销、长轮询领单与 MCP 结果回传（需 `features.distributed_fabric = true`，默认开启） |
| `POST /v1/fabric/reasoning/{register,unregister,poll,respond,rpc,mcp-bridge,mcp-reply}` & `GET /v1/fabric/reasoning/mcp-poll` | 统一鉴权边界（`Bearer` 或 `x-api-key`） | 推理面 `remote-peer` 直连 RPC、`molten reasoning-worker` 出站领单与跨节点 `local_mcp` 回调桥接（需 `features.distributed_fabric = true`，默认开启） |
| `GET /health` | 免鉴权诊断 | 存活、排空、`backends[]` 槽位、`features`、`executionPlanes`、`interceptors`、MCP 会话池与清理统计 |
| `POST /internal/mcp` | 仅限回环 IP + `x-bridge-mcp-token`（兼容 `x-molten-mcp-token`） | 回环 MCP 工具调用挂起、恢复与控制通道 |
| `POST /internal/hook` | 仅限回环 IP | `molten hook-gate` `PreToolUse` 封锁裁决通道 |

独立标准 MCP 服务端 `molten mcp-serve` 暴露的端点：
- `POST /mcp`（可通过 `--path` 自定义）：标准 MCP JSON-RPC 2.0 端点（`initialize`、`ping`、`tools/list`、`tools/call`），非本地请求一律强制 SSH 公钥认证。
- `POST /v1/auth/ssh/challenge`、`POST /v1/auth/ssh/verify`、`GET /v1/auth/whoami`：与 Hub 完全一致的 SSH 公钥挑战-验签端点。
- `GET /health`：返回 `mode: "mcp-serve"`、`path`、`enforceSshAlways` 与 `authorizedKeys` 计数。

### `GET /health` 响应示例（单进程双后端模式）

```json
{
  "ok": true,
  "draining": false,
  "mode": "acp",
  "driver": "acp",
  "backends": [
    {
      "id": "acp",
      "driver": "acp",
      "primary": true,
      "models": 6,
      "cooling": false,
      "mcpOnly": true,
      "capabilities": {
        "imageDirect": false,
        "safeShutdown": true,
        "probed": false,
        "source": "default",
        "timedOut": false,
        "fallback": { "imageDirect": true, "safeShutdown": false },
        "reasons": { "imageDirect": "default_conservative", "safeShutdown": "default_conservative" }
      }
    },
    {
      "id": "dsh",
      "driver": "dsh",
      "primary": false,
      "models": 4,
      "cooling": false,
      "mcpOnly": true,
      "capabilities": {
        "imageDirect": false,
        "safeShutdown": true,
        "probed": false,
        "source": "default",
        "timedOut": false,
        "fallback": { "imageDirect": true, "safeShutdown": false },
        "reasons": { "imageDirect": "default_conservative", "safeShutdown": "default_conservative" }
      }
    }
  ],
  "protocols": ["openai-chat", "openai-responses", "anthropic-messages"],
  "models": 10,
  "cooling": false,
  "features": {
    "multiPlane": true,
    "syscallInterceptors": true,
    "vaultRedaction": true,
    "distributedFabric": true
  },
  "executionPlanes": {
    "templates": [],
    "staticCount": 0,
    "dynamicCount": 0,
    "sessionBindings": 0,
    "workspaceBindings": 0,
    "liveBoundSessions": 0,
    "defaultPlane": null
  },
  "interceptors": {
    "interceptors": 1,
    "calls": 0,
    "shortCircuits": 0,
    "results": 0,
    "mutations": 0
  },
  "branches": 3,
  "live": ["sess-a1b2"],
  "liveCount": 1,
  "busySessions": 0,
  "mcpActiveCallbacks": 0,
  "mcpPools": 2,
  "mcpSessions": 1,
  "mcpCompactionTokens": 0,
  "maxLiveMcpSessions": 16,
  "mcpReadyGate": true,
  "mcpOnly": true,
  "sweep": null
}
```

当配置多后端时，顶层 `cooling` 仅在**全部** `backends[]` 同时处于冷却期时才为 `true`；单个后端限流可从 `backends[*].cooling` 精确观测。

## 4. 结构化日志字典

`<state-dir>/requests.jsonl` 采用按行 JSON 记录（内置 `LOG_MAX_BYTES`/`LOG_KEEP` 轮转，不受 `MOLTEN_LOG`/`BRIDGE_LOG` 环境变量影响），核心检索字段如下：

| 字段 | 常见取值与含义 |
|---|---|
| `rid` | 8 位十六进制单次 HTTP 请求追踪 ID（后台归档/系统事件记 `"-"`） |
| `backend` | 实际承接本轮推理的 `BackendSlot` ID（如 `"acp"`、`"dsh"`、`"claude-code"`、`"codex"`） |
| `how` | 主链路：`branch` / `continue` / `replay` / `ephemeral` / `tool_suspend` / `tool_resume` / `tool_replay` / `tool_interrupt` / `tool_orphan`；内建工具：`mcp_list` / `mcp_call` / `mcp_control` / `mcp_runtime` / `mcp_context_block` / `mcp_task_result`；生命周期：`mcp_ready_delayed` / `hook_denied` / `session_discarded` / `archived` / `temp_cleaned` / `shutdown` / `models` / `quota` |
| `why` | 分支与分流原因：`new` / `fork` / `backend-switch` / `queued-user` / `tool-image` / `session-gone` / `session-title` / `compaction` / `timeline-report` / `auto-review` / `suggestion` / `skill-suggestion` / `session-recap` |
| `status` | HTTP 响应码（如 `200`、`424` 凭据缺失/账号拒绝、`429` 限流/忙锁、`499` 客户端断连、`502` 上游故障、`503` 就绪超时或重启排空、`504` 超时取消） |
| 诊断指标 | `session`、`model`、`start`、`sent`、`prompt_bytes`、`dropped_blocks`、`resumed_notices`、`loaded`（热恢复命中记 `1`）、`round`、`tool`、`bg`、`section`、`ms`、`err` |

## 5. 生产运维与故障排查

### 与既有桥接实例及 `magpie` 网关并存部署

1. 若本机 `127.0.0.1:8318` 已运行其他本地代理，可在 `~/.config/molten/config.toml` 将 `port` 设为 `8319`，并开启 `[dsh] enabled = true`、`exclude_providers = ["magpie"]`。
2. 启动后校验双后端健康与防环目录：
   ```sh
   molten doctor
   curl -s http://127.0.0.1:8319/health
   curl -s -H "Authorization: Bearer <key>" http://127.0.0.1:8319/v1/models
   ```
   确认返回的 `data[*].id` 中同时包含 `acp` 与 `dsh` 模型，且**不含**任何 `molten/*` 或 `magpie` 反向代理模型。

### 常见状态码排障

- **`424 Failed Dependency`（`upstream backend credential missing` / `upstream refused the account`）**：
  - 含义：目标后端未登录或缺少上游 API Key（例如 `dsh` 使用 `deepseek-official` 路由但运行环境中未设置 `DEEPSEEK_API_KEY`，或 `agy` 登录态失效）。
  - 处置：在 `[dsh.env]` 或服务启动环境中补齐上游凭据；若本机 `dsh` 桌面端已登录 DeepSeek Account，可改用上文 `provider = "deepseek-account"` 与对应桌面端 `home`。也可重新登录对应上游 CLI；若触发了槽位保护冷却（无状态 `gemini-api` 路径 `401`/`403` 均冷却 `600s`；有状态路径无备槽可切时 `401` 冷却 `60s`、`403` 冷却 `600s`；failover 切备槽路径原槽冷却 `30s`），修复凭据后可等待冷却自然到期或在停止服务后清理 `state.db` 中的 `backend_cooldowns` 记录立即恢复。
- **`503 Service Unavailable`（`Retry-After: 2`）**：
  - 含义：上游子进程首次拉起较慢，`local_mcp` 未在 `mcp_ready_wait_ms` 内完成 `tools/list` 握手。
  - 处置：冷启动机器可适当调大 `mcp_ready_wait_ms`（如 `5000`）或 `mcp_ready_retries`（如 `2`）。
- **`429 Too Many Requests`**：
  - 若错误消息为 `another request in the same session is still in flight`，检查下游客户端是否对未透传唯一 `X-Session-Id` 的并发子代理共用了完全相同的首条 `user` 消息；
  - 若错误消息为 `cooling down (rate_limited)` 或 `cooling down (upstream_errors)`，表示该推理槽位命中了上游速率/订阅额度上限（`usage limit` / `credit limit` / `429`）或连续 3 次槽位级连接/超时故障（配置了 `fallback_slots` 时会自动切换健康备用槽位并保持粘性续接）。单会话本地 CLI 子进程异常退出不会计入槽位冷却，引擎会在首包发出前自动记录 `how = "session_rebuild_retry"` 并在同槽位静默重建一次新会话重试（常见场景食谱见 [USER_GUIDE.zh-CN.md](USER_GUIDE.zh-CN.md)）。

### 跨机 SSH 公钥鉴权与 `molten mcp-serve` 部署

1. **在 Hub 或执行端登记客户端 SSH 公钥**（类似 GitHub SSH Keys）：
   ```sh
   molten auth add-key ~/.ssh/id_ed25519.pub --label laptop
   molten auth list-keys
   ```
   若服务端置于 HTTPS 反向代理后但仍监听 `127.0.0.1`，可在 `[auth]` 设置 `require_ssh_auth = true`（或向 `molten mcp-serve` 传 `--require-ssh-auth`）；同时非回环 `X-Forwarded-For` / `Forwarded` / `X-Real-IP` 代理头也会自动触发非本地 SSH 强校验。
2. **在远端零密钥执行主机发布标准 HTTP(S) MCP**：
   ```sh
   molten auth add-key <hub-host.pub> --label hub
   molten mcp-serve --host 0.0.0.0 --port 8320 --mcp-stdio npx -y @modelcontextprotocol/server-filesystem /workspace
   ```
   随后在 Hub 的 `config.toml` 配置 `[[plane_endpoints]]` 指向 `http://<exec>:8320/mcp`（`mcp-serve` 自身监听明文 HTTP 并做 SSH 公钥换票鉴权，无需静态 `token`；如需 `https://`，请在前方部署 TLS 反向代理并填写反代地址）。NAT/内网主机则运行 `molten plane-worker --hub https://<hub> --plane <id> --mcp-stdio ...` 自动完成出站 SSH 认证。
3. **控制端跨机接入与即时吊销**：
   - `molten state/session/workspace/plane`、`molten mcp`、`molten connect` 与 `molten reasoning-worker` 指向非本地 `--hub` 时自动执行 SSH 认证与续期；
   - 外部 OpenAI/Anthropic 客户端（如 Claude Code、Codex）先执行 `molten auth login --hub https://<hub>` 获取持久 `Bearer` 令牌（默认 `token_ttl_secs = 0`，缓存于 `state.db`），并通过 `molten auth whoami --hub https://<hub>` 验证身份；
   - 执行 `molten auth remove-key <fingerprint-or-label>` 立即吊销该公钥及其全部在用令牌。

### 优雅重启、PID 活性护栏与 Trace 脱敏

- **优雅排空重启**：向 `molten` 发送 `SIGTERM` 后，服务自动置 `draining = true`（新请求返回 `503 Retry-After: 3`），随后每 100ms 轮询在途轮次，等待其全部到达安全点（已结束，或已 `tool_suspend` 等待客户端执行工具），上限 `shutdown_drain_ms`；再次发送信号可跳过等待。排空结束后才把在途已发送轮次的最新 `v=2` 检查点以增量 UPSERT 写入 `state.db`（`session_branches`），取消仍未到达安全点的上游调用并关闭全部 `local_mcp` 池；工具挂起中的会话无需等待，重启后客户端回传工具结果时经冷回放接续，重启后下一轮请求通过 `session/load` / `session/resume` 无缝热恢复，同时 `$MOLTEN_VAULT` 凭 `vault.key` 与 `state.db`（`vault_handles`）跨重启保持可逆还原。
- **自动唤醒 PID 活性自愈**：`molten up` / `molten connect` 在复用本地服务前检查 `autowake-serve.pid` 对应进程存活状态，自动清理僵死残留 PID 文件，同时保留仍在运行的守护进程。
- **隔离联调**：验证新配置或升级上游 CLI 时，务必使用独立 `MOLTEN_DIR=/tmp/molten-dev` 与 `--port` 启动临时实例，切勿直接覆盖正在承载活跃会话的状态目录。
- **Trace 隐私安全**：`[acp.trace]` 默认 `redact = false`，会在 `0600` 快照中保留原始请求头与会话正文。排查完毕后应立即关闭并清理 `<state-dir>/traces/`；向外部提交 Issue 或 PR 前必须设置 `redact = true`。
