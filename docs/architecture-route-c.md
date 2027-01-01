# 架构：Rust Bridge 与 Orca 插件

[使用指南](usage.md) · [管理 API](admin-api.md) · [构建与部署](../BUILD.md)

```text
企业微信 Smart Bot / HTTPS Callback
              │
           Rust Bridge  ─── SQLite（任务、会话、执行/投递、去重）
              │
           Orca CLI（Direct / Mail / Terminal）
              │
           企微结果回传

Orca 插件 ── 127.0.0.1 管理 API ── Rust Bridge
```

## 分工

| 模块 | 责任 |
|---|---|
| Rust 进程 | 企微连接、验签、媒体、权限、会话、审批顺序、任务调度、持久化、Orca 投递、回传 |
| SQLite | 消息去重、会话映射、原请求绑定、历史、任务状态与恢复 |
| 插件 `worker.js` | 回环 API、Sidecar 发现、安装与生命周期、状态栏 |
| 插件 `index.html` | 健康状态、账号/路由、群协作、任务中心、会话、统计、文件策略 |

Sidecar 独立运行，Orca 关闭时可继续。插件能力为 `trusted-worker`，只声明 `workspace:read` 和 `storage:own`。子进程受宿主沙盒限制时显示手动启动指引；不将管理令牌传进面板。已存在外部服务时先识别和附着，不重复启动。

## 状态与边界

- 执行状态与投递状态分开。恢复未提交的任务或重发结果不会重做已执行任务；未知执行需核对原请求。
- 编号停止只控制 Bridge 等待与回传，原请求未核实终态前隔离同目标后续任务。`/steer` 的限制见 [设计](live-steering-design.md)。
- 确认模式按持久入站顺序提交；全局/账号/目标限流分别设置。
- 文件策略默认会话范围，远程默认关闭；本机可信目录和远程主机覆盖独立管理。
- 新增企微账号只接受扫码，重绑、Orca Bot 创建、群协作有独立确认。不自动切换既有路由。

## 源码入口

| 文件 | 责任 |
|---|---|
| `src/main.rs`, `config.rs`, `setup.rs` | 进程、配置、热加载、首次绑定 |
| `src/wecom/*`, `crypto.rs`, `media.rs` | 企微协议、验签、媒体 |
| `router.rs`, `orca.rs`, `transport.rs` | 路由及 Orca CLI/SSH |
| `admission.rs`, `dispatch.rs` | 审批顺序和并发 |
| `task_journal.rs`, `task_run.rs`, `session.rs`, `delivery.rs` | 持久任务、执行/投递、会话、恢复 |
| `output_scope.rs`, `file_policy_settings.rs` | 输出目录及授权 |
| `admin.rs`, `telemetry.rs`, `soul_sync.rs` | 管理 API、指标、群协作 |

## 安装与分发

优先安装独立插件 ZIP（manifest、前后端、README 与 PNG 资源）。Sidecar 按平台及插件自身版本下载对应的 GitHub Release 包，校验 `SHA256SUMS.txt` 和二进制版本后安装，不自动选择其他版本。没有有效二进制或配置时显示明确状态。

源码 manifest 位于 `orca-plugin/`，仓库根 Git URL 不支持直接识别。Orca Catalog 可指定子目录，但需要真实提交与内容哈希，正式发布时生成；不提供伪造的占位索引。不同安装来源须按 Orca 的实际授权流程处理。

## 验收

Windows 已验证真实企微单聊、重启、异常退出、针对性断连、文件回传、进度、审批次序；多账号/群隔离与升级回滚通过隔离测试。正式商店安装、真实多账号/群联动及连续运行仍需验收，详见 [记录](windows-acceptance-20270101.md)。
