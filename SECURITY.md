# Security Policy

## 部署定位与信任边界

`molten` 面向单机个人开发与受控内网研发环境，用于通过官方 ACP、stdio MCP 与 Hooks 契约实现本地多协议编码客户端与有状态推理运行时的分平面互操作，不作为面向不可信公网用户的多租户网关设计。

默认配置下服务仅绑定本机回环地址 `127.0.0.1:8318`。跨机、跨容器或经反向代理暴露时，**所有非本地流量一律强制要求 GitHub 风格 SSH 公钥认证**（拒绝静态 `key` 返回 `401`），仅经 `molten auth add-key` 登记在 `authorized_keys` 中的公钥方可通过标准 HTTP/HTTPS 完成挑战-签名换票，并建议前置 TLS 反向代理或私有网络边界。

## 内建安全防线

- **Fail-Closed 启动阻断与非本地 SSH 强鉴权**：
  - 配置加载阶段若 `key` 为空白且未配置受信任 SSH 公钥，或在非回环 `host`（非 `localhost` / `127.x.x.x` / `::1`）上仍保留示例占位值 `CHANGE_ME` 且未配置 SSH 公钥，进程直接拒绝启动。`acp` 或 `dsh` 启用 `mcp_only = true` 时，若钩子文件（`hooks.json`）或原生插件禁用补丁（`dsh-molten.patch.yml`）写盘失败，同样阻断启动。
  - **统一非本地 SSH 公钥边界（Hub 与 `molten mcp-serve` 共用）**：只要满足任一条件——监听非回环地址、显式开启 `auth.require_ssh_auth = true` / `--require-ssh-auth`、TCP 对端 IP 非回环、或请求携带非回环 `X-Forwarded-For` / `Forwarded` / `X-Real-IP` 代理头（代理头仅能提权触发强鉴权，永不降权）——服务端一律拒绝静态 `key`（`401`），强制执行 `POST /v1/auth/ssh/challenge` -> 系统 `ssh-keygen -Y sign` -> `POST /v1/auth/ssh/verify`（`ssh-keygen -Y verify` 验签，零自研密码学、无需 SSH 隧道），签发短期标准 `Bearer molten_ssh_<hex>` 令牌（默认 `3600s`，缓存于 `0600` 权限的 `<state-dir>/ssh_tokens.json`）；调用 `molten auth remove-key` 删除公钥后，对应指纹下已签发的全部会话令牌立即吊销失效。
- **回环内部端点与会话令牌隔离**：`POST /internal/mcp` 与 `POST /internal/hook` 强制校验连接来源 IP 必须为回环地址；回环 MCP 通道使用高熵随机令牌（`x-molten-mcp-token`）鉴权，并在多后端与无 `_meta` 客户端场景下实行按后端、按会话 1:1 令牌隔离，杜绝跨会话串流。
- **各上游推理驱动原生工具封锁（执行权留客户端）**：
  - `acp` 驱动默认 `mcp_only = true`，通过静态自举的 `molten hook-gate` 校验 `PreToolUse` 事件：仅放行 `call_mcp_tool`、`mcp_*` 以及经路径规范化反穿越校验（拒绝 `..`、空字节、相对路径与目录尾斜杠）的 `/antigravity-cli/mcp/<server>/<file>` schema 读取，其余上游原生文件/Shell/子代理工具一律拒绝。
  - `dsh` 驱动（`dsh --profile acp`）默认 `mcp_only = true`，自动生成 `<state-dir>/dsh-molten.patch.yml` 禁用全部 15 个内置 `tool-*` 原生插件，并同步在隔离工作区写入 `workspace/hooks.json` 双重兜底。
  - `claude-code` 驱动默认启用 `--tools ""`、`--strict-mcp-config` 与 `--mcp-config <loopback.json>`，从 CLI 参数层彻底关闭原生工具集。
  - `codex` 驱动默认保留本地 `config.toml`（不用 `--ignore-user-config`/`--strict-config`，保留 `memory`/`notify` 等配置），注入 `sandbox_mode="read-only"`、`approval_policy="never"`、`features.shell_tool=false`、`agents.enabled=false` 等 29 项 `-c` 覆盖，并注入带预置 `trusted_hash`（`hooks.state` 固定 session-flags key）的 `PreToolUse` hook 执行 `molten hook-gate --dialect codex`（`onFailure="block"`、超时 10s，hook 本地裁决失败关闭）。门禁精确匹配回环 MCP 前缀（`mcp__<server>__<非空工具名>`），拒绝原生工具与未授权 MCP（含 `read_mcp_resource`）；`strict_mcp = true` 时额外以 `enabled=false` 禁用 `CODEX_HOME/config.toml` 顶层非回环 MCP server。回环 MCP 经 `-c mcp_servers.*` 注入并按会话绑定 `--session-id`。
- **控制标签防注入与防路由自环**：
  - 历史解析层对用户输入中的伪造控制标记（`<system-reminder>`、`<task-notification>`、`[context-block]`、`[omitted]`）执行转义，并对行首裸 `/` 插入 `U+200B` 防止触发上游 CLI 斜杠命令。
  - 多后端模型目录摄入自动剔除 `exclude_providers` 前缀族（`magpie`、`magpie-*`、`magpie_*`）与 `molten/*` 自引用条目，防止本地网关双向同步导致请求放大死循环。
- **最小权限落盘与有界自动回收**：状态目录（默认 `~/.config/molten`）按 `0700` 创建，配置、会话索引、外置上下文块（`context/`）、溢写输出（`spill/`）、冷却账本与 trace 快照在 Unix 平台上以原子写配合 `0600` 权限落盘，并受文件数、总字节数与 TTL 定期回收约束。
- **控制面 MCP 与标准 `molten mcp-serve` 零信任边界**：
  - `[features]`（`multi_plane`、`syscall_interceptors`、`vault_redaction`、`distributed_fabric`）默认全部 `false`；关闭状态下 `POST /v1/mcp/control` 与 `/v1/fabric/*` 返回 `404`。
  - 开启时遵循统一鉴权边界（本机回环接受常量时间静态 `key` 或 SSH `Bearer` 令牌，非本地强制 SSH 公钥认证）；执行面 ID 强制校验 `^[a-z0-9][a-z0-9_-]{0,31}$` 且受各驱动 `allowed_planes` 交集白名单上限约束，`molten_plane_list` 绝不回显模板内锁定的 `params` 值。
  - 独立发布执行端标准 MCP 的 `molten mcp-serve` 共用同一非本地 SSH 公钥认证边界，绝不内置任意远程 Shell/文件执行器，仅桥接宿主显式声明的本地 stdio/HTTP 标准 MCP 服务。
  - 模型可见的控制面工具（14 项 `molten_*` 工具）绝不在网关内部静默自执行，一律豁免执行面参数注入并经 `tool_suspend` 退回下游控制客户端走权限审批。
- **写盘前对称 `$MOLTEN_VAULT` 盲态脱敏与已知局限**：
  - 启用 `features.vault_redaction = true` 时，`VaultSyscallInterceptor` 基于 9 类内置凭据规则与自定义线性 DFA 正则（编译状态机上限 `1 MiB`，防范正则回溯 DoS），**在写入 `spill/` 磁盘文件之前**将敏感文本置换为定长 `$MOLTEN_VAULT_<16-hex>` 句柄，并在出站 `tool_suspend` 前递归还原嵌套 JSON 参数；`molten_vault_status` 仅返回规则名与掩码 SHA-256 摘要，永不回流明文。
  - **已知局限**：句柄表仅驻留进程内存（单会话上限 `4,096` 句柄，进程重启即清空以杜绝秘密落盘），且仅针对 UTF-8 文本输出做确定性模式匹配，不覆盖图片/二进制流或未注册规则的非结构化自然语言秘密。
- **受控远程媒体抓取**：下游 `image_url` 远程抓取限制传输协议、MIME 白名单（`png`/`jpeg`/`gif`/`webp`）、连接超时与 `max_image_bytes` / `max_turn_media_bytes` 字节上限。

## Trace 调试快照风险提示

可选的三阶段 trace 记录器（`[acp.trace]` 或 `MOLTEN_TRACE_DIR`）默认 `redact = false`，以便在本地复现复杂协议分叉时保留完整入站 HTTP 头、请求体、摘要链与出站 blocks。

- 仅在受控本地排障期间临时开启 trace，排障结束后立即关闭并清理 `<state-dir>/traces/`。
- 向公开 Issue 或 Pull Request 附加诊断材料前，必须先设置 `redact = true` 重新采集并人工复核；`redact = true` 会自动掩码鉴权头、`Bearer` / `molten_*` / `sk-*` / `AIza*` 令牌模式及内联 base64 媒体载荷。

## 漏洞报告

若发现影响 `molten` 执行面封锁、钩子路径反穿越裁决、回环令牌鉴权、秘密泄露或拒绝服务的安全缺陷，请勿在公开 Issue 中披露可利用细节。

请通过受控私密渠道提交报告：
- 若代码托管仓库已启用 GitHub Security Advisories，请通过 **Security -> Report a vulnerability** 页面私密提交。
- 报告请附：受影响的 `molten` 版本或提交哈希、涉及的上游驱动（`acp` / `dsh` / `claude-code` / `gemini-api` / `codex`）、最小脱敏复现配置与预期/实际行为对比。

提交前请确认已移除所有真实 API Key、网关密钥、个人机器绝对路径及私有会话内容。

## 安全更新支持范围

安全修复面向当前 `main` 分支及最新 `v*` 正式发布标签对应的版本。
