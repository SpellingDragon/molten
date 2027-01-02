# Security Policy

## 部署定位与信任边界

`molten` 面向单机个人开发与受控内网研发环境，用于通过官方 ACP、stdio/HTTP MCP 与 Hooks 契约实现本地多协议编码客户端与有状态推理运行时的分平面互操作，不作为面向不可信公网用户的多租户网关设计。

默认配置下服务仅绑定本机回环地址 `127.0.0.1:8318`。跨机、跨容器或经反向代理暴露时，**所有非本地流量一律强制要求 GitHub 风格 SSH 公钥认证**（拒绝静态 `key` 返回 `401`），仅经 `molten auth add-key` 登记在 `authorized_keys` 中的公钥方可通过标准 HTTP/HTTPS 完成挑战-签名换票，并建议前置 TLS 反向代理或私有网络边界。

## 内建安全防线

- **Fail-Closed 启动阻断与非本地纯 Rust SSH 强鉴权**：
  - 配置校验（`MoltenConfig::validate_with_state_dir`）识别显式 `key`、inline `authorized_keys`、`authorized_keys_file` 以及状态目录盘上既有的 `authorized_keys` 文件；若全部缺失，或在非回环 `host`（非 `localhost` / `127.x.x.x` / `::1`）上仍保留占位值 `CHANGE_ME` 且无有效 SSH 公钥，进程直接拒绝启动。`acp` 或 `dsh` 启用 `mcp_only = true` 时，若钩子文件（`hooks.json`）或原生插件禁用补丁（`dsh-molten.patch.yml`）写盘失败，同样阻断启动。
  - **统一非本地 SSH 公钥边界（Hub 与 `molten mcp-serve` 共用）**：只要满足任一条件——监听非回环地址、显式开启 `auth.require_ssh_auth = true` / `--require-ssh-auth`、TCP 对端 IP 非回环、或请求携带非回环 `X-Forwarded-For` / `Forwarded` / `X-Real-IP` 代理头（代理头仅能提权触发强鉴权，永不降权）——服务端一律拒绝静态 `key`（`401`），强制执行 `POST /v1/auth/ssh/challenge` -> `POST /v1/auth/ssh/verify`（服务端使用纯 Rust `ssh-key` 库在内存中完成 SSHSIG `namespace = "molten"` 验签；客户端常规私钥同样纯 Rust 签名，仅硬件 `sk-*` 密钥、加密私钥与 `ssh-agent` 回退系统 `ssh-keygen -Y sign`）。签发的标准 `Bearer molten_ssh_<hex>` 令牌持久化于 `0600` 权限的 `<state-dir>/state.db`（`ssh_issued_tokens` / `ssh_client_tokens` 表），默认 `token_ttl_secs = 0`（随公钥保留在 `authorized_keys` 中持久有效，也可配置正数 TTL）；调用 `molten auth remove-key` 删除公钥后，对应指纹下已签发的全部会话令牌立即吊销失效。
- **回环内部端点与会话令牌隔离**：`POST /internal/mcp` 与 `POST /internal/hook` 强制校验连接来源 IP 必须为回环地址；回环 MCP 通道使用高熵随机令牌（主发 `x-bridge-mcp-token`，兼容 `x-molten-mcp-token`）鉴权，并在多后端与无 `_meta` 客户端场景下实行按后端、按会话 1:1 令牌隔离，杜绝跨会话串流。
- **全驱动上游原生工具封锁（执行权留客户端）**：
  - `acp` 驱动默认 `mcp_only = true`，通过静态自举的 `molten hook-gate` 校验 `PreToolUse` 事件：仅放行 `call_mcp_tool`、`mcp_*` 以及经路径规范化反穿越校验（拒绝 `..`、空字节、相对路径与目录尾斜杠）的 `/antigravity-cli/mcp/<server>/<file>` schema 读取，其余上游原生文件/Shell/子代理工具一律拒绝。
  - `dsh` 驱动（`dsh --profile acp`）默认 `mcp_only = true`，自动生成 `<state-dir>/dsh-molten.patch.yml` 禁用全部 15 个内置插件（14 个 `tool-*` 插件加 `mcp-resources`），并同步在隔离工作区写入 `workspace/hooks.json` 双重兜底。
  - `claude-code` 驱动默认启用 `--tools ""`、`--strict-mcp-config` 与 `--mcp-config <loopback.json>`，从 CLI 参数层彻底关闭原生工具集。
  - `codex` 驱动默认保留本地 `config.toml`（不用 `--ignore-user-config`/`--strict-config`，保留 `memory`/`notify` 等配置），注入 `sandbox_mode="read-only"`、`approval_policy="never"`、`features.shell_tool=false`、`agents.enabled=false` 等 29 项 `-c` 覆盖，并注入带预置 `trusted_hash`（`hooks.state` 固定 session-flags key）的 `PreToolUse` hook 执行 `molten hook-gate --dialect codex`（`onFailure="block"`、超时 10s，hook 本地裁决失败关闭）。门禁精确匹配回环 MCP 前缀（`mcp__<server>__<非空工具名>`），拒绝原生工具与未授权 MCP（含 `read_mcp_resource`）；`strict_mcp = true` 时额外以 `enabled=false` 禁用 `CODEX_HOME/config.toml` 顶层非回环 MCP server。回环 MCP 经 `-c mcp_servers.*` 注入并按会话绑定 `--session-id`。
- **控制标签防注入、模型路由隔离与防自环**：
  - 历史解析层的 `sanitize_single_line` 仅作用于单行预览/摘要字段，对命中的内部控制标签与上下文块/省略标记执行圆括号转义清洗，多行用户正文原样透传、不做全局标签替换（正文隔离依赖结构化消息构造与边界包裹），并对行首裸 `/` 插入 `U+200B` 防止触发上游 CLI 斜杠命令。
  - 多后端模型目录摄入自动剔除 `exclude_providers` 前缀族（`magpie`、`magpie-*`、`magpie_*`）与 `molten/*` 自引用条目，防止本地网关双向同步导致请求放大死循环；非 Gemini 命名的未知模型在未命中槽位目录并经内联平面后缀重试与节流刷新后仍失败时直接返回 `400 invalid_request_error`，绝不泄漏至 `gemini-api`；已挂载 `gemini-api` 时，`gemini-*`/`gemini-api/` 前缀/`auto` 等 `is_gemini_api_routable_model` 范围内的模型可由 `gemini-api` 正常兜底。
- **最小权限落盘、统一 SQLite 单真相与跨会话访问隔离**：
  - 状态目录（默认 `~/.config/molten`）按 `0700` 创建，核心状态集中落盘于 `0600` 权限的单一 SQLite WAL 数据库 `<state-dir>/state.db` 与 `0600` 权限的 `vault.key`、`config.toml`、`authorized_keys`，并由仓库 `.gitignore` 默认忽略防止运行态产物误提交。
  - 外置上下文块（`context/`）、溢写输出（`spill/`）与 trace 快照在 Unix 平台上以原子写配合 `0600` 权限落盘，分别按各自策略回收：`spill/` 受 `24h` TTL（`spill_retention_hours`）、`500` 文件数与 `64 MiB` 总字节约束；`context/` 的 TTL（`context_orphan_hours` 默认 `1h`）仅清理孤儿目录，`200` 目录数 / `64 MiB` 上限约束冷目录；`traces/` 快照仅按 `max_entries`（默认 `200`）条数轮转，无总字节上限与 TTL。
  - `GET /v1/sessions/:session_id/context/:block_id` 对 `spill-*` 溢写块强制校验目标会话归属权（基于会话真实引用的溢写清单），跨会话或孤儿 `spill-*` 读取一律 fail-closed 返回 `404`。
- **统一认证 MCP 总线与零信任执行面边界**：
  - `[features]` 四项核心能力（`multi_plane`、`syscall_interceptors`、`vault_redaction`、`distributed_fabric`）默认全开为 `true`（可显式配置 `false` 关闭）。
  - 统一自描述总线 `POST /v1/mcp` 与兼容路由 `POST /v1/planes/:plane_id/mcp` 均由 `control_mcp` 统一认证处理链承接（不存在平行无鉴权平面路由），遵循同一鉴权边界（本机回环接受常量时间静态 `key` 或 SSH `Bearer` 令牌，非本地强制 SSH 公钥认证）；纯本地无分离平面时不暴露占位工作区工具。
  - 执行面 ID 强制校验 `^[a-z0-9][a-z0-9_-]{0,31}$`，且仅允许路由至已声明的 `execution_planes` 模板或已注册的活跃 Fabric 执行面，`molten_plane_list` 绝不回显模板内锁定的 `params` 值；分离平面运行期自动剥离模型误传的子代理 `isolation` 参数，防止在控制端误创本地工作树。
  - 独立发布执行端标准 MCP 的 `molten mcp-serve` 共用同一非本地 SSH 公钥认证边界，绝不内置任意远程 Shell/文件执行器，仅桥接宿主显式声明的本地 stdio/HTTP 标准 MCP 服务。
  - 模型可见的 17 项 `molten_*` 控制工具绝不在网关内部静默自执行，一律豁免执行面参数注入并经 `tool_suspend` 退回下游控制客户端走权限审批。
- **单源、重启安全的 AEAD `$MOLTEN_VAULT` 盲态脱敏与已知局限**：
  - `TurnEngine`、`McpPoolManager` 与统一 `ControlMcpState` 共享唯一 `Arc<SessionVaultStore>` 与 `Arc<InterceptorChain>` 实例，消除跨路径裂脑。
  - `VaultSyscallInterceptor` 基于 9 类内置凭据规则与自定义线性 DFA 正则（编译状态机上限 `1 MiB`，防范正则回溯 DoS），将敏感文本置换为定长 `$MOLTEN_VAULT_<16-hex>` 句柄，并在以下全部落盘/转发路径生效：**写入 `spill/` 磁盘文件前、写入 `>32 KiB` 外置上下文块 `cb-*.txt` 前、以及故障转移/冷重建重放合成消息发往备用上游前**；子代理会话自动继承父会话 Vault 作用域，共享同一句柄池且删除子代理不会误清父会话句柄。
  - 句柄映射使用 `ChaCha20-Poly1305` AEAD 配合 `0600` 权限 `<state-dir>/vault.key` 加密持久化于 `state.db`（`vault_handles` 表），中枢重启后仍可安全还原而不落盘明文；`molten_vault_status` 返回 `ruleNames`、`sessionId`、`policy` 与 `handles`（每项含句柄名 `handle`、规则名 `rule` 与掩码摘要 `maskedDigest`），永不回流秘密明文；遇到未知或已失效句柄时严格 fail-closed 拒绝外发。
  - **已知局限**：脱敏仅针对 UTF-8 文本与 JSON 参数做确定性模式匹配，不覆盖图片/二进制流或未注册规则的非结构化自然语言秘密；若需隔离本地磁盘风险，务必妥善保护 `<state-dir>/vault.key` 与 `state.db` 的宿主用户权限。
- **受控远程媒体抓取**：下游 `image_url` 远程抓取限制传输协议、MIME 白名单（`png`/`jpeg`/`gif`/`webp`）、连接超时与 `max_image_bytes` / `max_turn_media_bytes` 字节上限。

## Trace 调试快照风险提示

可选的三阶段 trace 记录器（`[acp.trace]` 或 `MOLTEN_TRACE_DIR`）默认 `redact = false`，以便在本地复现复杂协议分叉时保留完整入站 HTTP 头、请求体、摘要链与出站 blocks。

- 仅在受控本地排障期间临时开启 trace，排障结束后立即关闭并清理 `<state-dir>/traces/`。
- 向公开 Issue 或 Pull Request 附加诊断材料前，必须先设置 `redact = true` 重新采集并人工复核；`redact = true` 会自动掩码敏感请求头（`Authorization`、`Proxy-Authorization`、`x-api-key`、`api-key`、`Cookie`、`Set-Cookie`、`x-bridge-mcp-token`、`x-molten-mcp-token`）、`Bearer <token>`、`sk-` 后接至少 12 位字符、`AIza` 后接至少 20 位字符的令牌模式及内联 base64 数据载荷；代码无专门匹配裸 `molten_*` 令牌的专属正则，非上述 Header/Bearer 位置出现的自定义 `molten_*` key 仍须人工复核。

## 漏洞报告

若发现影响 `molten` 执行面封锁、钩子路径反穿越裁决、回环令牌鉴权、秘密泄露或拒绝服务的安全缺陷，请勿在公开 Issue 中披露可利用细节。

请通过受控私密渠道提交报告：
- 若代码托管仓库已启用 GitHub Security Advisories，请通过 **Security -> Report a vulnerability** 页面私密提交。
- 报告请附：受影响的 `molten` 版本或提交哈希、涉及的上游驱动（`acp` / `dsh` / `claude-code` / `gemini-api` / `codex`）、最小脱敏复现配置与预期/实际行为对比。

提交前请确认已移除所有真实 API Key、网关密钥、个人机器绝对路径及私有会话内容。

## 安全更新支持范围

安全修复面向当前 `main` 分支及最新 `v*` 正式发布标签对应的版本。
