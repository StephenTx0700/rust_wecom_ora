# Orca 市场发布

WeComOrca 面向个人非商业使用及 LICENSE 允许的非商业组织免费提供完整功能，无试用期限、付费功能锁或软件许可证密钥；商业使用须另行书面授权。第三方模型/服务的费用不由本项目承担。标准 [PolyForm Noncommercial](../LICENSE) 不变。

Orca 要求上架插件免费安装和使用。是否接受上述非商业授权边界，仍需 Orca 确认；不得隐藏限制或为上架更改授权标签。此流程准备第三方**社区目录**上架，不会获得 Orca 官方认证标志，也不向官方维护的仓库提交第三方插件代码。

## 1. 默认行为

常规 Build & Release 不触发市场发布。独立 GitHub Action **Orca Marketplace (optional)**：

| 参数 | 默认 | 用途 |
|---|---|---|
| source_tag | 空 | 空时预览所选提交；正式发布必须填已发布的稳定 tag，例如 v1.0.0 |
| publish_to_marketplace | false | 只导出并校验候选；true 时才允许执行独立发布 job |

预览不需要市场仓库或发布密钥，不打 tag、不修改 GitHub 外部仓库。Action 只生成 orca-marketplace-candidate（根目录 manifest、JS/HTML、许可、配图和 Skill 源文件；无 EXE、ZIP、原生模块或运行数据），使用 Orca 官方固定版本验证器。执行环境须能下载官方验证器依赖。

## 2. 正式上架前设置（确认政策后）

1. 权利人确认 Orca 接受免费非商业、商业另行授权及外部 Bridge 分发模式。说明 trusted-worker 的主机权限、本地进程、回环管理和本地统计用途。
2. 准备同一 GitHub 所有者下独立、公开、非 fork 的空仓库（默认分支 main，例如 StephenTx0700/wecom-orca-plugin），设置 orca-plugin topic。已有非本流程管理的仓库不允许覆盖。
3. 在主项目 GitHub Settings → Secrets and variables → Actions 中配置：
   - Variable ORCA_MARKETPLACE_REPOSITORY：专用市场仓库 owner/repo。
   - Variable ORCA_MARKETPLACE_POLICY_CONFIRMED：仅在获得政策确认后设为 true；默认留空/false。
   - Secret ORCA_MARKETPLACE_TOKEN：仅目标仓库 Contents read/write 的细粒度凭证；不要提交源码仓库，不需要授权修改 topic。
   - Environment orca-marketplace：建议设置发布审批及凭证访问限制。
4. 先从主仓库生成并发布匹配 tag 的正式 GitHub Release，必须包含四平台安装包、Plugin ZIP、Skill ZIP 和 SHA256SUMS.txt。验证真实安装与升级，再手动触发该工作流，填 source_tag，开启 publish_to_marketplace。
5. 脚本验证发布范围、源 tag/版本/全部安装包、目标 topic 和文件摘要，原子推送目标 main 与新版本 tag，不覆盖现有 tag 或删除旧版本。市场插件安装 Bridge 时固定下载当前插件对应的正式 tag，拒绝不匹配的二进制。

完成推送不等于上架成功。在 https://orca.dev/plugins/owner/repo 及 Orca Settings → Plugins 查看社区索引与安装状态。若策略不接受或检查失败，停止，不采用绕过方式。

[Orca 目录发布规则](https://orca.dev/plugins/add) · [上架政策](https://github.com/stablyai/orca/blob/main/docs/reference/plugin-listing-policy.md) · [贡献说明](https://github.com/stablyai/orca-plugins/blob/main/CONTRIBUTING.md)

## 3. 本地预览

以独立基线工作区为根目录：

    python .github/scripts/orca_marketplace.py prepare --out-dir marketplace-dist/plugin --source-repository StephenTx0700/rust_wecom_orca --allow-dirty-preview
    orca plugin validate marketplace-dist/plugin --json

这只适用于未打 tag 的本地候选，不可用于正式推送。目录需不存在；重复预览请选择新输出目录。正式发布由工作流执行。
