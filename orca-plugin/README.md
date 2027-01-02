# 企业微信 Bridge · Orca 插件

Orca 1.4.248+。插件管理本机 Rust Bridge、企微连接及任务，不替代桥接服务。

![封面](assets/cover.png)

## 安装

1. 从 [GitHub Releases](https://github.com/StephenTx0700/wecom_orca/releases) 下载并解压 `wecom-orca-bridge-orca-plugin.zip`。
2. Orca 插件管理中安装解压目录，或执行 `orca plugin install <目录>`，按提示确认权限。
3. 打开「企业微信 Bridge」。已有 Bridge 会自动识别；无二进制时点击下载并安装，自动下载与插件版本匹配的正式 Bridge，并验证 Release SHA256 与二进制版本。
4. 缺配置时，在终端运行 `wecom-orca-bridge setup --config <配置路径>`，按向导扫码，再回面板启动。

源码开发：在项目根执行 `orca plugin validate orca-plugin --json`，再按 Orca 实际授权流程安装本地目录。Manifest 位于 `orca-plugin/`；仓库根 Git URL 不直接支持子目录 manifest。切换安装来源时按 Orca 提示处理。

## 使用

| 功能 | 入口 |
|---|---|
| 健康、状态栏、启停、自检 | 概览 |
| 新增扫码 / 重绑、路由、独立创建 Orca Bot | 账号与路由 |
| 选择现有转发 Bot，确认 SOUL 与 Mail 路由 | 群协作 |
| 按账号、状态和编号查询，等待任务取消 | 任务中心 |
| 全局会话映射、运行统计及近期任务 | 会话记录、统计 |
| 执行策略 | Agent 与触发 |
| 自动检测 Orca 工作区、本机/SSH 目录浏览、产物与回传权限 | 工作目录与文件 |

新增企微账号必须扫码成功后提交；取消不覆盖现有账号。重绑和停用需二次确认。新建 Orca Bot 要在 Orca 审批，成功不改变现有路由。

任务详情的命令复制后在原企微会话发送。`/stop ID` 停止 Bridge 回传，不保证下游 Agent 终止；`/add ID 内容` 安排后续任务。文件权限保存后安全重启生效，空列表不代表所有目录。`/dirs` 查看当前会话的执行位置和回传限制。目录中心检测的是 Bridge/SSH 用户权限，不替代 Orca 的 Agent 工作区权限。选择账号后在「工作目录与文件」检测目标、使用工作区或推荐目录、检测权限，再预填交付/上下文/回传目录。全局授权在高级区折叠显示；账号和 SSH 主机覆盖独立保存。路径使用实际执行系统的绝对路径，不自动跨主机复制或扩大权限。

产物优先写入会话交付目录；工具无法指定输出位置时，Agent 可复制本轮产物（保留原件、不覆盖），返回交付后的 `FILE:` 路径。

## 图示

| 账号绑定 | 路由与 Bot |
|---|---|
| ![账号绑定](assets/shot-1-overview.png) | ![路由与 Bot](assets/shot-2-routing.png) |
| **群协作** | **任务中心** |
| ![群协作](assets/shot-3-group.png) | ![任务中心](assets/shot-4-stats.png) |
| **会话与统计** | **Agent 与权限** |
| ![会话与统计](assets/shot-5-sessions.png) | ![Agent 与权限](assets/shot-6-agent.png) |

配图使用实际面板和模拟数据。源码 Windows 环境可执行 `node scripts/shot/make-assets.mjs` 重新生成，不读取真实配置或会话。

## 运维

- 状态栏约每 15 秒刷新，区分在线、部分在线、重连、离线、停用、被顶替与不可用。
- 通过配置或 `WECOM_BRIDGE_BIN`、`WECOM_BRIDGE_CONFIG` 选择本机 Bridge。若宿主不允许启动子进程，采用手动启动。
- 管理 API 仅回环访问；管理令牌不暴露给前端。排障记录进程 PID、构建 Git SHA 和实际 SHA256。
- 运行中需要升级时先确认任务完成、备份、优雅停止再替换，不强杀或覆盖数据库。

完整使用与技术文档见 [项目仓库](https://github.com/StephenTx0700/wecom_orca) 对应发行标签的 README、使用指南和 BUILD。

## 授权

PolyForm Noncommercial 1.0.0；个人非商业使用及许可证允许的非商业组织免费使用完整功能，无试用期限、付费功能锁或软件许可证密钥；商业用途需另行书面授权。第三方服务或模型费用由其提供方决定。安装包附 LICENSE、NOTICE、COMMERCIAL.md 及第三方许可声明。

## Agent Skill

发布包内附 `skills/wecom-orca/`，也可下载独立 `wecom-orca-bridge-skill.zip`。在插件 ZIP 的解压根目录（或源码仓库根目录）执行，例如：

```powershell
python skills/wecom-orca/scripts/install.py --agent codex --user
```

重新打开 Agent，选择 wecom-orca，提出“帮我配置 WeComOrca 并检查企微连接”。Skill 仅供外部 Agent 安装、配置和运维管理，不替代 Bridge，也不需要安装到每个接收企微任务的 Bot。
