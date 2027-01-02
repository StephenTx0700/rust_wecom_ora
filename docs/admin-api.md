# 管理 API 与状态

[English](admin-api.en.md) · [构建与部署](../BUILD.md)

## 接口

默认监听 `127.0.0.1:9488`，所有接口需要 `X-Admin-Token`。本机管理令牌通过 `data/admin.json`（或托管目录发现文件）获取。令牌可访问全库管理数据，不是企微用户权限；不要输出、分享或提交。

| 方法与路径 | 用途 |
|---|---|
| GET `/api/status?account=ops` | 账号、连接、配置摘要、版本、构建 Git SHA |
| GET `/api/targets` | Orca Bot、群组、终端 |
| GET `/api/doctor` | 本机健康、自检和最多 5 个远程 SSH 目标检查 |
| GET `/api/metrics` | 进程、连接、执行、投递和上传指标 |
| GET `/api/sessions` | 全库会话映射（管理员视图） |
| GET `/api/stats` | 全库轮次、近 7 日趋势和投递统计 |
| GET `/api/tasks?account=ops&page=1&status=running&id=12` | 按账号、页、状态或编号筛选；具体运行中编号可查看原请求进度 |
| POST `/api/tasks/cancel-waiting` | `{"account":"ops","id":12}`，只取消并发等待，已离开等待返回冲突 |
| POST `/api/settings` | 账号路由、规则等热更新 |
| POST `/api/directories` | 当前绑定路由的目录发现、检测和有限浏览 |
| GET/POST `/api/file-policy` | 当前与已保存目录策略；保存后安全重启生效 |
| POST `/api/accounts` | 新扫码凭证新增，不允许手填 Bot ID/Secret |
| POST `/api/accounts/enabled` | `{"account_id":"ops","enabled":false}`，启停与热加载 |
| POST `/api/pair/start` / GET `/api/pair/status` / POST `/api/pair/apply` | 配对流程；已有账号绑定定向执行，新账号使用 `pair_key=__new__` 暂存，再调用新增 |
| POST `/api/orchestration/create-bot` | 通过现有 Bot 发起 Orca 创建审批，不自动切路由 |
| POST `/api/orchestration/setup` | 确认后配置群协作的 SOUL 和 Mail 路由 |
| POST `/api/reload` | 重新加载支持热更新的配置 |
| POST `/api/shutdown` | 请求优雅停机，不是硬中断 |

只读调用示例（在受保护的本机环境给 `ADMIN_TOKEN` 赋值，不打印令牌）：

```bash
curl -fsS -H "X-Admin-Token: $ADMIN_TOKEN" http://127.0.0.1:9488/api/metrics
```

目录中心：`{"account_id":"ops","op":"discover"}` 获取当前默认路由、主机、Orca 工作区及建议。后续 `browse` / `inspect` / `prepare` 必须提供 `path`、`expected_target`、`expected_location`、`expected_host`（本地为 null），和返回的路由一致；服务端拒绝过期路由。仅 prepare 创建服务端推荐目录，inspect 仅在本机写入并清理随机标记；远程检查不写入。目录操作不修改权限配置。

文件策略写入请求的 `scope` 为 `global`（`local_roots`, `remote_roots`）、`account`（`account`, `inherit`, `roots`）或 `host`（`host`, `inherit`, `roots`）。空列表不是授权所有目录；接口返回待重启提示。

## 任务状态

| 状态 | 意义 |
|---|---|
| `approval` / `received` | 等确认/已接收 |
| `waiting` / `queued` | 等待并发名额/会话队列 |
| `running` | 正在执行 |
| `delivered` | 首轮结果已送达 |
| `delivery_failed` | 已有结果，首轮投递失败 |
| `unknown` | 执行结果待核实，不自动重放 |
| `recoverable` | 未提交，可按当前规则恢复 |
| `rejected` | 已拒绝，满足条件可重试 |
| `stopped` / `cancelled` | 已停止 Bridge 等待/已取消；不证明 Agent 停止 |
| `command` / `ignored` | 控制命令/忽略消息 |

执行、投递分别记录；恢复和重发不重复写助手历史，同一消息 ID 按账号去重。

## 指标与日志

- `turns_*`：Orca 执行结果；`delivery_*`：企微投递尝试（首轮、恢复和手动重发分别计数）。
- `upload_*`：入站附件同步 Orca；`wecom_media_upload_*`：实际企微媒体上传。不是同一指标。
- `turn_p50_ms` / `turn_p95_ms` 使用有效时延样本，未知执行不编造耗时。进程计数重启归零，SQLite 任务保留。
- 记录运行版本、`git_sha`、PID、实际二进制 SHA256；判断升级前后是否相同不能只看版本号。
- `turn_id` 用于关联日志。`--log-file` 优先于 `[logging].file`，默认 10 MiB × 3 轮转。避免公开日志、发现文件及备份中的敏感信息。

源码架构见 [路线 C](architecture-route-c.md)，用户操作见 [使用指南](usage.md)。
