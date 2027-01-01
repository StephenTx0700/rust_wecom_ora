# 构建与部署

[English](BUILD.en.md) · [日常使用](docs/usage.md) · [管理 API](docs/admin-api.md)

运行预编译发行包不需要 Rust；本页的编译、开发和发版命令应在源码仓库执行。

## 1. 编译环境

Rust stable、Cargo、Git、C 编译器（bundled SQLite）。Orca CLI 用于实际运行；Node.js 用于插件测试，Python 3.11+ 用于打包和集成测试。

| 系统 | 默认编译准备 |
|---|---|
| Windows x64 | Visual Studio Build Tools（Desktop development with C++、Windows SDK）；也可用 GNU/MinGW GCC |
| macOS | `xcode-select --install`；Intel 或 Apple Silicon |
| Linux | GCC、make、pkg-config（Debian/Ubuntu：`sudo apt install build-essential pkg-config`） |

```bash
rustup update stable
cargo build --locked --release
```

Windows 便携 GNU 环境：安装 `stable-x86_64-pc-windows-gnu`，把 MinGW-w64 的 bin 加入 PATH。

```powershell
rustup default stable-x86_64-pc-windows-gnu
$env:PATH = "C:\tools\mingw64\bin;" + $env:PATH
$env:CC = "gcc"; $env:CXX = "g++"
cargo build --locked --release
```

默认使用本地 Web 配置向导。可选 GPUI：`cargo build --locked --release --features gui`。Windows GUI 需 MSVC、Windows SDK/CMake，必要时设置 `GPUI_FXC_PATH`；macOS 需完整 Xcode，Linux 需 Wayland/X11、fontconfig、Vulkan 开发包。CI 发行默认版，不含 GPUI。

## 2. 启动及配置

解压发行包进入根目录；仓库开发时也可用相同脚本。

| 操作 | Windows | macOS / Linux |
|---|---|---|
| 启动 | `powershell -ExecutionPolicy Bypass -File scripts\start.ps1` | `bash scripts/start.sh` |
| 后台启动 | 加 `-Daemon` | 加 `--daemon` |
| 优雅停止 | `scripts\stop.ps1` | `bash scripts/stop.sh` |
| 仅重启 | `scripts\start.ps1 -Restart` | `bash scripts/start.sh --restart` |
| 源码升级 | `scripts\deploy.ps1 -Restart` | `bash scripts/deploy.sh --restart` |

默认管理端定位本地配置目录的 `data/admin.json`，再核对配置路径与进程。可指定 Windows `-ConfigPath` / `-AdminFile` 或 Unix `--config` / `--admin-file`。Unix 运行脚本需要 `curl` 及 `python3` 或 `jq`。

首次缺少配置时启动向导；源码/安装包中的示例配置不包含真实凭证。可直接使用二进制（Windows 路径加 `.exe`）：

```bash
wecom-orca-bridge --version --json
wecom-orca-bridge setup --config config.toml
wecom-orca-bridge pair --config config.toml --account ops --terminal bot:wecom-bridge-ops
wecom-orca-bridge bind-orca --config config.toml
wecom-orca-bridge --config config.toml --log-file data/bridge.log
```

`--version` 和 `--version --json` 只打印版本及构建 Git SHA，不读取配置、不启动服务。源码路径、实际运行二进制和配置路径以管理状态为准。

常用环境变量：

| 变量 | 配置 |
|---|---|
| BRIDGE_MODE | mode（ws_bot / callback / dual） |
| ORCA_CLI_BIN / ORCA_TERMINAL / ORCA_FROM_TERMINAL | CLI、目标、编排发件终端 |
| ORCA_BASE_URL / ORCA_TOKEN | HTTP 后端 |
| ADMIN_LISTEN_ADDR / ADMIN_TOKEN | 管理回环监听、令牌 |
| WECOM_LOG_FORMAT | 日志格式 text / compact / json |

企微账号凭证不经环境变量注入，新增智能机器人需扫码。示例字段见 [config.example.toml](config.example.toml)。保护 `config.toml`、备份及 `data/`；一个数据库只运行一个 Bridge 调度实例。

## 3. 自动化检查

在源码根执行（离线已缓存依赖时加 `--offline`）：
Windows 部署脚本模拟测试：`powershell -ExecutionPolicy Bypass -File tests/deployment_scripts_smoke.ps1`。

```bash
cargo test --locked --all-targets
cargo check --locked
node tests/task_panel_smoke.cjs
node tests/metrics_panel_smoke.cjs
node tests/status_bar_smoke.cjs
node tests/bot_creation_panel_smoke.cjs
node tests/account_entrypoints_smoke.cjs
node tests/file_policy_panel_smoke.cjs
node tests/sidecar_lifecycle_smoke.cjs
node tests/sidecar_release_version_smoke.cjs
python tests/agent_skill_smoke.py
python tests/release_packaging_smoke.py
orca plugin validate orca-plugin --json
```

安装 Python 的 `aiohttp` 并 `cargo build --locked` 后：

```bash
python tests/bridge_loopback.py
python tests/bridge_recovery_loopback.py
python tests/bridge_multiscope_loopback.py
```

集成测试只使用独立临时数据库、模拟企微及回环地址。可选真实数据库只读副本检查（需本机配置及磁盘空间）：

```bash
cargo test --locked --lib verify_installed_database_copy -- --ignored
```

## 4. 安全升级与回滚

先提交并确认工作区干净，再在独立目录构建候选，避免覆盖正在运行的程序：

```powershell
git rev-parse HEAD
cargo build --locked --release --target-dir target/acceptance-candidate
& ./target/acceptance-candidate/release/wecom-orca-bridge.exe --version --json
Get-FileHash target/acceptance-candidate/release/wecom-orca-bridge.exe -Algorithm SHA256
python tests/bridge_upgrade_rollback_loopback.py target/release/wecom-orca-bridge.exe target/acceptance-candidate/release/wecom-orca-bridge.exe
```

其他平台去掉 `.exe`，使用 `sha256sum` 或 `shasum -a 256`。回滚测试只使用临时数据库。

正式升级流程：

1. 等待任务完成，备份旧二进制、配置和一致性数据库副本。
2. 先构建、校验候选，再优雅停止准确归属的旧进程。不得仅凭 PID 或端口强杀。
3. 原子替换并保留 `.previous`；启动后核对 PID、运行路径、Git SHA、连接和文件摘要。
4. Windows/Unix 源码部署确认候选退出失败时恢复旧二进制、保留 `.failed`（不自动启动旧进程）；macOS 保留旧备份供核对后回滚。任何情况不自动恢复旧数据库或配置。

运行中的源代码提交不等于构建提交。版本、`git_sha`、二进制 SHA256 和源码干净提交一起记录。

24 小时稳定性采样（安装 `psutil`）：

```bash
python tests/bridge_soak_monitor.py --out data/acceptance/soak.jsonl --samples 1441 --interval 60
```

聚合连接、任务、投递、上传、内存、句柄、线程及存储变化；按 PID/版本分别评价连续时段。参见 [Windows 实机验收](docs/windows-acceptance-20270101.md)。

## 5. CI 与发行包

[GitHub Actions](https://github.com/StephenTx0700/wecom_orca/actions) 手动运行只出构建产物；正式发布使用新的 `vX.Y.Z` 推送事件。Cargo、Cargo.lock 项目版本、插件 manifest 和 Tag 一致。

| 目标 | 完整包 |
|---|---|
| Windows x64 | wecom-orca-bridge-x86_64-pc-windows-msvc.zip |
| Linux x64 | wecom-orca-bridge-x86_64-unknown-linux-gnu.tar.gz |
| macOS Intel | wecom-orca-bridge-x86_64-apple-darwin.tar.gz |
| macOS Apple Silicon | wecom-orca-bridge-aarch64-apple-darwin.tar.gz |

另有 `wecom-orca-bridge-orca-plugin.zip`、`wecom-orca-bridge-skill.zip` 和 `SHA256SUMS.txt`。完整包包含一个平台根目录、二进制、示例配置、许可、公共文档、部署脚本、可独立安装的 Orca 插件目录、Agent Skill 目录及同版本 Skill ZIP。首次安装只需对应系统的完整包；两个独立 ZIP 供组件单独安装或更新。独立插件包无二进制，由 Sidecar 根据平台与插件自身版本下载并核验完整包，不回退到其他版本。独立 Skill 包用于 Codex、Cursor 等 Agent；参见 [Skill 指南](docs/agent-skills.md)。

下载后核对同次 Release 的 SHA256，Windows 示例：

```powershell
Get-FileHash .\wecom-orca-bridge-x86_64-pc-windows-msvc.zip -Algorithm SHA256
```

在对应版本提交生成并验证构建产物，不夹带本地真实配置、数据库、日志、编译目录或截图原始工程。

Cargo.lock 更新后，运行 python .github/scripts/third_party_notices.py 更新声明并复核新增许可。CI 逐平台校验。可选 GUI 不属于默认发布构建，另行分发前须审查依赖。

## 6. 开机自启

Linux 推荐用户级 systemd，确保能访问本机 Orca CLI：

```bash
bash scripts/install-systemd.sh
systemctl --user status wecom-orca-bridge
journalctl --user -u wecom-orca-bridge -f
bash scripts/install-systemd.sh --uninstall
```

macOS launchd（用户登录后启动）：

```bash
bash scripts/deploy-macos.sh --dir /path/to/wecom-orca-bridge
# 预编译：--bin /path/to/wecom-orca-bridge；更新插件：--plugin
bash scripts/install-macos-launchd.sh status --dir /path/to/wecom-orca-bridge
bash scripts/install-macos-launchd.sh restart
bash scripts/install-macos-launchd.sh uninstall
```

使用外部服务管理器时由同一管理器控制生命周期，不同时启动第二个实例。

## 7. 常见构建故障

- 找不到 link.exe / gcc：安装对应 C 工具链；GUI 版需额外 SDK。
- 找不到 Orca CLI：运行 `bind-orca --cli <绝对路径>`，确认 Orca 桌面已启动。
- 扫码失败：重试扫码并检查网络/upstream 连接；可使用 `pair --account <id>`，不通过面板手填凭证绕过。
- 配置端口或进程归属不明确：先检查管理发现文件与实际 PID，不强杀。

技术实现见 [架构](docs/architecture-route-c.md)，接口及指标见 [管理 API](docs/admin-api.md)。


### 发行来源与验签

桥接 CLI 的 --version --json 、管理 API 和插件概览展示构建来源。source_id 是源码和构建配置标识，非二进制唯一指纹；自报信息不代表官方发行。安装包内含 BUILD_PROVENANCE.json，发行清单 RELEASE_PROVENANCE.json 记录六个产物的 SHA-256 和字节数。

GitHub Actions 可选 Ed25519 签名：配置仓库 Secret WECOMORCA_RELEASE_SIGNING_KEY（PKCS#8 PEM 私钥）、Variable WECOMORCA_RELEASE_SIGNING_PUBLIC_KEY（SPKI PEM 公钥）；设 WECOMORCA_RELEASE_SIGNING_REQUIRED=true 即要求签名必须成功。未配置时清单明确标为 unsigned。私钥不得进代码或发行包。

在安装包配套 Skill 中使用 Python 和 Node.js 22 独立验证：

    python skills/wecom-orca/scripts/verify_release.py --asset <archive> --checksums SHA256SUMS.txt --manifest RELEASE_PROVENANCE.json --signature RELEASE_PROVENANCE.sig --public-key <trusted-public.pem> --tag v1.0.0

从独立可信渠道获取公钥，不信任安装包附带公钥。Sidecar 自动下载当前仅校验 SHA-256，不是独立验签。本阶段不增加激活、用户跟踪或功能限制。
