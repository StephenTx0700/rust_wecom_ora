# Agent Skill 使用指南

[English](agent-skills.en.md)

WeComOrca Skill 让外部 Agent 协助安装、配置、检测和运维插件及 Bridge。现有 Orca Bot 接收企微任务的链路无需调整，也不用逐个安装 Skill。

## 1. 安装 Skill

**首次安装（推荐）：只下载对应系统的完整平台包。** 从 [GitHub Releases](https://github.com/StephenTx0700/rust_wecom_orca/releases) 选 Windows、Linux 或 macOS 的安装包，核对同一 Release 的 SHA256 后解压。目录中已经包含 Bridge、Orca 插件、部署脚本、Skill 目录和可直接导入的 Skill ZIP。

将解压后的完整目录交给外部 Agent，或先安装其中的 Skill，再给 Agent 提供完整目录路径。Agent 优先利用已有文件，不需要再次下载独立插件包或 Skill 包。

Windows 示例（在完整包解压根目录中，Python 3.10+）：

```powershell
python skills/wecom-orca/scripts/install.py --agent codex --user
```

需要 GUI 导入时，选择完整包根目录中的 `wecom-orca-bridge-skill.zip`；客户端支持导入文件夹时也可选择 `skills/wecom-orca/`。然后让 Agent 在原完整包目录里安装插件、配置并启动 Bridge。

已有 Bridge，仅需安装或更新 Skill：可单独下载 `wecom-orca-bridge-skill.zip`，核对摘要后解压进入 `wecom-orca` 目录，执行 `python scripts/install.py --agent codex --user`。独立 ZIP 只是便捷分发，不是额外依赖。macOS/Linux 可用 `python3`。

| Agent | `--agent` 参数 | 安装位置（项目 / 用户） |
|---|---|---|
| Codex、OpenCode | `codex` / `opencode` | `.agents/skills` / `~/.agents/skills` |
| Cursor、Grok Build | `cursor` / `grok-build` | `.cursor/skills` / `~/.cursor/skills` |
| Claude Code | `claude` | `.claude/skills` / `~/.claude/skills` |
| Gemini CLI | `gemini` | `.gemini/skills` / `~/.gemini/skills` |
| CodeBuddy、TRAE CLI、Qoder CLI | `codebuddy` / `trae` / `qoder` | 各自 Skill 目录；Qoder China 也可选 `qoder-cn` |
| Hermes | `hermes` | 已有用户 profile 的 `skills` 目录 |
| 通用 | `universal` | `.agents/skills` / `~/.agents/skills` |

`--user` 安装到用户级目录；`--project` 指定已有工作区。例如：

```powershell
python scripts/install.py --agent cursor --project "D:\Projects\my-project"
python scripts/install.py --agent grok-build --user
```

把示例工作区改为实际路径。Hermes 使用 `--user`，自定义 profile 时设置实际的 `HERMES_HOME`。如果客户端提供本地 Skill 导入界面，也可导入整个目录。安装器不覆盖已有不同内容的 Skill，不修改 Bridge 配置。

ChatGPT：有 Skills 上传权限的工作区可在 Plugins → Skills → Add → Upload 导入独立 ZIP，以产品和工作区实际权限为准。云端 Agent 必须另有获授权的本机执行环境，不能直接访问用户电脑的回环服务。

## 2. 调用

重新打开 Agent 会话，确认 Skill 列表能看到 `wecom-orca`。Codex 可通过 `$wecom-orca` 选择；支持斜杠调用的客户端可使用 `/wecom-orca`，也可直接描述需求。

可直接向 Agent 发送：

- 帮我在本机安装 WeComOrca，配置企微扫码绑定，并选择现有 Orca Bot。
- 把指定企微账号的路由绑定到 Orca 中的 Codex Bot。
- 检查 Bridge 连接为何离线、任务为何未送达。
- 核对当前版本并给出安全升级方案。

Agent 会先识别本机 Orca、已有 Bridge 和目标账号，再使用合适的官方 CLI 或管理面板。扫码、授权、重绑、群协作等操作仍按原流程确认。配置结束后，建议在企微单聊发送一条无副作用的测试消息，确认仅收到一次对应回复。

## 3. 检查与排障

可直接在 Skill 目录使用只读助手：

```powershell
python scripts/verify_release.py --asset "D:\Downloads\wecom-orca-bridge-skill.zip" --checksums "D:\Downloads\SHA256SUMS.txt"
python scripts/probe.py --admin-file "D:\WeComOrca\data\admin.json" --config "D:\WeComOrca\config.toml"
```

替换为实际文件路径。探测器仅访问本机聚合健康接口，不输出管理 Token、不启动或重启服务；在线状态不等于真实企微回复已送达。具体账号、路由和任务操作见 [使用指南](usage.md)。

参考：[Agent Skills 规范](https://agentskills.io/specification)、[ChatGPT Skills](https://help.openai.com/en/articles/20001066-skills-in-chatgpt)、[Orca Skills](https://github.com/stablyai/orca/blob/main/docs/site/content/docs/cli/skills.mdx)。
