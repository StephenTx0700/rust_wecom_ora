# WeComOrca

[English](README.en.md)

企业微信与 Orca Agent 的桥接服务。通过企业微信发起任务，Orca 执行并原路返回结果、图片和文件。

![WeComOrca](orca-plugin/assets/cover.png)

## 功能

- 智能机器人 WebSocket 长连接，自建应用 HTTPS 回调。
- 多企微账号、独立 Orca 路由与群协作。
- 任务排队、审批、进度查询、异常恢复和结果重发。
- Orca 内嵌管理面板、在线状态栏、会话统计、Orca 工作区检测与本机/SSH 文件回传授权。

## 安装与使用

需要已安装 Orca 桌面端及 CLI。插件要求 Orca 1.4.248 或更高版本。

**方式一：下载安装包（推荐）**

从 [GitHub Releases](https://github.com/StephenTx0700/wecom_orca/releases) 下载对应系统的完整包并解压，进入解压后的目录：

| 系统 | 启动 |
|---|---|
| Windows | `powershell -ExecutionPolicy Bypass -File scripts\start.ps1` |
| macOS / Linux | `bash scripts/start.sh` |

首次运行按向导扫码绑定企微机器人，选择 Orca Bot 或终端。完成后可直接在企微单聊发送消息；群聊默认需 @ 机器人。

**方式二：在 Orca 中安装插件**

下载 `wecom-orca-bridge-orca-plugin.zip`，解压后在 Orca 的插件管理中安装该目录，完成权限确认。打开「企业微信 Bridge」，按提示下载桥接程序、初始化配置并启动。详见 [插件说明](orca-plugin/README.md)。

**方式三：由外部 Agent 协助安装与管理**

下载并解压对应系统的完整包，将其中 `skills/wecom-orca/`（或内置 `wecom-orca-bridge-skill.zip`）导入 Codex、Cursor、Grok Build 等 Agent，再将解压目录交给 Agent 并提出“帮我安装 WeComOrca、绑定企微并检查连接”。不必再次下载插件和 Skill。无需给接收企微任务的 Orca Bot 重复安装 Skill。详见 [Skill 安装与使用](docs/agent-skills.md)。

## 常用操作

- `/tasks`：查看最近任务。
- `/progress 12`：查看任务 #12 的已确认执行进度。
- `/cancel 12`：取消排队任务。
- `/stop 12`：停止该任务的 Bridge 等待和回传，不保证 Orca Agent 已停止。
- `/resume 12`：恢复未提交的任务；`/resend 12`：重发已有结果，不重新执行。

发送 `/dirs` 查看当前会话执行位置和回传限制；管理员在「工作目录与文件」检测工作区、设置交付目录和账号/主机授权；空授权不等于允许所有目录。

完整指令、账号扫码、路由和文件回传见 [使用指南](docs/usage.md)。

## 文档

| 文档 | 内容 |
|---|---|
| [使用指南](docs/usage.md) | 日常使用、账号、路由、任务和权限 |
| [Agent Skill](docs/agent-skills.md) | 安装、调用、配置及排障 |
| [构建与部署](BUILD.md) | 开发环境、安装包、部署、回滚、验收 |
| [管理 API](docs/admin-api.md) | 管理接口、指标与任务状态 |
| [架构](docs/architecture-route-c.md) | Rust Bridge 与 Orca 插件职责 |
| [原任务指令追加设计](docs/live-steering-design.md) | 当前限制与后续设计 |
| [Windows 实机验收](docs/windows-acceptance-20270101.md) | 已验证场景和剩余验收 |

## 许可证

[PolyForm Noncommercial 1.0.0](LICENSE)。个人非商业使用及许可证允许的非商业组织均可免费使用完整功能，无试用期、付费功能锁或软件许可证密钥；商业用途需另行书面授权。详见[商业授权](COMMERCIAL.md)、[版权声明](NOTICE)和[第三方许可](THIRD_PARTY_NOTICES.txt)。
