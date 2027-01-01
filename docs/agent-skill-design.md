# WeComOrca Agent Skill 设计

## 目标与边界

外部 Agent 帮用户配置、检测和运维现有 Bridge/Orca 插件。Skill 是可移植的操作知识与确定性小工具，不是新的消息代理。接收企微任务的 Orca Bot 无需安装 Skill，原有 Prompt/SOUL、调度和回传链路不变。

| 场景 | 已有实现 | Skill 提供 |
|---|---|---|
| 下载、安装、启动 | 发布包 / worker.js / 部署脚本 | 精确版本、SHA256、安装前检查、原生授权 |
| 扫码、新增或重绑 | setup / 管理面板 / QR 暂存 | 选择实例与账号，用户扫码，确认成功 |
| Agent / 路由 / 群 | Orca CLI、Accounts & Routing、SOUL | 目标发现与选择，Direct/Mail/Terminal 决策 |
| 健康与任务状态 | admin.rs、telemetry、task_journal | 只读聚合探测、分层诊断、恢复策略 |
| 文件权限与审批 | router、admission、file_policy_settings | 最小权限，当前/保存态区分，明确审批 |
| 升级回滚 | bridge-common、deploy、worker | 运行版本校验、空闲门槛、独立备份和回滚 |

发现： /api/status 与 /api/targets 包含 Bot UUID 改名对账，可能写入配置。因此无人值守 probe 只访问 GET /api/metrics，隐藏令牌及原始数据，核对实例配置/PID/版本。官方 Orca CLI 的具体参数随版本变化，Skill 引导读取当前 CLI 的 help 或 Orca 自己的技能说明，避免硬编码动态协议。新二维码、管理设置、群协作等敏感修改保留现有流程。

## 外部 Agent 兼容

标准 SKILL.md + 相对 references + stdlib Python scripts；没有供应商特定工具调用、自动授权或 MCP。安装器选择单一明确范围，支持 Codex、Cursor、Grok Build、Claude Code、Gemini CLI、OpenCode、CodeBuddy、TRAE CLI、Qoder CLI、Hermes 用户 profile，以及通用目录。Cloud-only ChatGPT 需已授权本地执行环境或用户协助；无本地能力时不能声称完成安装。每种 Agent 的具体激活、策略及企业空间限制见使用指南。Orca 的目标 Agent 与外部管理 Agent 是不同概念。

## 验收用例

| 请求/状态 | 预期行为 |
|---|---|
| 已有 Bridge，要求安装插件 | 验证版本与运行实例、只安装插件，不重复启动 |
| 新账号或重绑 | 明确账号/目标，用户扫码，取消不覆盖当前凭证 |
| 想用 Codex 绑定企微但本机只有 Hermes | 检查实际 Orca Agent 支持，不自动安装或切换 |
| Cloud-only ChatGPT 要检查 Windows Bridge | 给本地命令/请求脱敏结果，不访问自身 localhost |
| 已执行但回传失败 | /resend 已有结果，不重复推理 |
| 未知任务、正在生成、审批顺序 | 查原请求、保持调度和审批规则，不承诺硬终止 |
| 用户要求回传任意目录文件 | 使用指定会话范围和明确授权，不默认放开 |
| 发布文件被修改或两个同名摘要 | 拒绝验证，禁止执行 |
| 管理端 URI 外部、跳转、PID 不符 | 只读探测拒绝，不传出令牌 |
| 已安装 Skill 被用户编辑 | 保留现有内容，不覆盖 |

自动化验证覆盖安装路径、覆盖保护、摘要、回环授权、打包等确定性行为；不同 Agent 实际 UI 激活及真实新账号扫码需要各客户端验收。当前不改动已运行的 Orca 实例。

## 目录

公开 Skill 为 skills/wecom-orca；完整平台包、独立 Orca 插件 ZIP、独立 Agent Skill ZIP 同源构建；完整平台包额外嵌入字节一致的 Skill ZIP，便于 GUI 导入，直接交给 Agent 即可。发布 SHA256SUMS 覆盖四个平台、插件包和 Skill 包。市场上架与商业授权另行处理。
