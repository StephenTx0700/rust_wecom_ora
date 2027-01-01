# Build and deployment

[中文](BUILD.md) · [User guide](docs/usage.en.md) · [Admin API](docs/admin-api.en.md)

Prebuilt distributions do not require Rust. Run source build, developer and release commands from the repository.

## 1. Build prerequisites

Rust stable, Cargo, Git and a C compiler (bundled SQLite). Orca CLI is needed at runtime; Node.js for plugin tests and Python 3.11+ for packaging/integration tests.

| Platform | Default build prerequisites |
|---|---|
| Windows x64 | Visual Studio Build Tools (Desktop development with C++, Windows SDK), or GNU/MinGW GCC |
| macOS | `xcode-select --install`; Intel or Apple Silicon |
| Linux | GCC, make, pkg-config (Debian/Ubuntu: `sudo apt install build-essential pkg-config`) |

```bash
rustup update stable
cargo build --locked --release
```

Portable Windows GNU: install `stable-x86_64-pc-windows-gnu` and add MinGW-w64 bin to PATH.

```powershell
rustup default stable-x86_64-pc-windows-gnu
$env:PATH = "C:\tools\mingw64\bin;" + $env:PATH
$env:CC = "gcc"; $env:CXX = "g++"
cargo build --locked --release
```

The default binary has a local Web setup wizard. Optional GPUI: `cargo build --locked --release --features gui`. Windows GPUI requires MSVC, SDK/CMake and optionally `GPUI_FXC_PATH`; macOS requires full Xcode, Linux Wayland/X11, fontconfig and Vulkan development packages. CI distributes the default non-GPUI build.

## 2. Startup and configuration

Enter the extracted package root. The same scripts work in the development checkout.

| Action | Windows | macOS / Linux |
|---|---|---|
| Start | `powershell -ExecutionPolicy Bypass -File scripts\start.ps1` | `bash scripts/start.sh` |
| Background | add `-Daemon` | add `--daemon` |
| Graceful stop | `scripts\stop.ps1` | `bash scripts/stop.sh` |
| Restart only | `scripts\start.ps1 -Restart` | `bash scripts/start.sh --restart` |
| Source upgrade | `scripts\deploy.ps1 -Restart` | `bash scripts/deploy.sh --restart` |

Discovery checks configuration paths and process identity from `data/admin.json`. Specify Windows `-ConfigPath` / `-AdminFile` or Unix `--config` / `--admin-file` when needed. Unix scripts require curl and python3 or jq.

First startup opens the setup wizard if no valid configuration exists. Sample configs contain no real credentials. The executable is also accessible directly (add `.exe` on Windows):

```bash
wecom-orca-bridge --version --json
wecom-orca-bridge setup --config config.toml
wecom-orca-bridge pair --config config.toml --account ops --terminal bot:wecom-bridge-ops
wecom-orca-bridge bind-orca --config config.toml
wecom-orca-bridge --config config.toml --log-file data/bridge.log
```

`--version` and `--version --json` only print build metadata without configuration or service startup. Check the actual process path and config in admin status.

Common environment overrides:

| Variable | Configuration |
|---|---|
| BRIDGE_MODE | mode (ws_bot / callback / dual) |
| ORCA_CLI_BIN / ORCA_TERMINAL / ORCA_FROM_TERMINAL | CLI, target, orchestration sender |
| ORCA_BASE_URL / ORCA_TOKEN | HTTP backend |
| ADMIN_LISTEN_ADDR / ADMIN_TOKEN | Loopback listener and token |
| WECOM_LOG_FORMAT | text / compact / json |

WeCom account credentials are not provided through environment variables; new Smart Bots require QR pairing. See [config.example.toml](config.example.toml). Protect config, backups and `data/`; run one dispatcher per database.

## 3. Automated tests

Run from the source root (add `--offline` when dependencies are cached):
Windows mocked deployment validation: `powershell -ExecutionPolicy Bypass -File tests/deployment_scripts_smoke.ps1`.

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

Install Python `aiohttp` and build with `cargo build --locked`:

```bash
python tests/bridge_loopback.py
python tests/bridge_recovery_loopback.py
python tests/bridge_multiscope_loopback.py
```

Loopbacks use disposable DBs, mocked WeCom and loopback only. Optional read-only local DB copy test requires local config and disk space:

```bash
cargo test --locked --lib verify_installed_database_copy -- --ignored
```

## 4. Safe upgrade and rollback

Commit first and verify a clean tree. Build the candidate separately from the running executable:

```powershell
git rev-parse HEAD
cargo build --locked --release --target-dir target/acceptance-candidate
& ./target/acceptance-candidate/release/wecom-orca-bridge.exe --version --json
Get-FileHash target/acceptance-candidate/release/wecom-orca-bridge.exe -Algorithm SHA256
python tests/bridge_upgrade_rollback_loopback.py target/release/wecom-orca-bridge.exe target/acceptance-candidate/release/wecom-orca-bridge.exe
```

On UNIX omit `.exe` and use `sha256sum` or `shasum -a 256`. The rollback test uses a disposable database.

Production:

1. Wait for in-flight work; back up current binary, config and a consistent DB copy.
2. Build and verify the candidate before gracefully stopping the correctly identified old process. Never kill based on PID or port alone.
3. Replace atomically, retain `.previous`, start and verify PID, executable path, Git SHA, connection and digest.
4. Source deployment on Windows/Unix restores the previous binary when the failed candidate is confirmed exited and keeps `.failed` (does not automatically restart the old process); macOS retains the previous backup for verified rollback. Never automatically overwrite live DB or config.

Record version, build `git_sha`, binary SHA256 and clean commit together; HEAD alone does not prove dirty source.

24-hour aggregate soak (install `psutil`):

```bash
python tests/bridge_soak_monitor.py --out data/acceptance/soak.jsonl --samples 1441 --interval 60
```

Track connections, execution, delivery, uploads, memory, threads, handles and storage; count different PIDs/versions separately. See [Windows acceptance](docs/windows-acceptance-20270101.md).

## 5. CI and release artifacts

Manual [GitHub Actions](https://github.com/StephenTx0700/wecom_orca/actions) runs produce build artifacts only. Formal releases require a new pushed `vX.Y.Z` tag. Cargo.toml, Cargo.lock package version, plugin manifest and tag agree.

| Target | Full archive |
|---|---|
| Windows x64 | wecom-orca-bridge-x86_64-pc-windows-msvc.zip |
| Linux x64 | wecom-orca-bridge-x86_64-unknown-linux-gnu.tar.gz |
| macOS Intel | wecom-orca-bridge-x86_64-apple-darwin.tar.gz |
| macOS Apple Silicon | wecom-orca-bridge-aarch64-apple-darwin.tar.gz |

Also `wecom-orca-bridge-orca-plugin.zip`, `wecom-orca-bridge-skill.zip` and `SHA256SUMS.txt`. Full archives include a platform root, executable, sample config, license, public documentation, deployment scripts, an installable Orca plugin directory, the Agent Skill folder and its matching Skill ZIP. Only one full archive is needed for first-time installation; standalone ZIPs are optional component installs. The standalone plugin includes no executable; Sidecar downloads the verified platform archive matching the plugin version, never an arbitrary latest release. The independent Skill ZIP is installed into supported Agents; see the [Agent Skill guide](docs/agent-skills.en.md).

Verify against the same release checksum. Windows:

```powershell
Get-FileHash .\wecom-orca-bridge-x86_64-pc-windows-msvc.zip -Algorithm SHA256
```

Build and validate at the intended commit; never package live config, database, logs, build folders or raw screenshot projects.

After updating Cargo.lock, run python .github/scripts/third_party_notices.py and review new licenses. CI verifies each target. Optional GUI is outside the default release and needs a separate review before distribution.

## 6. Autostart

Linux user-level systemd (recommended for access to local Orca):

```bash
bash scripts/install-systemd.sh
systemctl --user status wecom-orca-bridge
journalctl --user -u wecom-orca-bridge -f
bash scripts/install-systemd.sh --uninstall
```

macOS user LaunchAgent:

```bash
bash scripts/deploy-macos.sh --dir /path/to/wecom-orca-bridge
# Prebuilt: --bin /path/to/wecom-orca-bridge; plugin: --plugin
bash scripts/install-macos-launchd.sh status --dir /path/to/wecom-orca-bridge
bash scripts/install-macos-launchd.sh restart
bash scripts/install-macos-launchd.sh uninstall
```

Use the same service manager for lifecycle control; do not launch a competing instance.

## 7. Common failures

- Missing link.exe / gcc: install the corresponding C toolchain; GUI requires extra SDKs.
- Orca CLI not found: `bind-orca --cli <absolute-path>`; ensure Orca Desktop is running.
- QR failure: retry pairing and check network/upstream availability; use `pair --account <id>` rather than bypassing the QR-only add API.
- Ambiguous process/listener ownership: inspect admin discovery and actual PID before stopping; do not force-kill.

See [architecture](docs/architecture-route-c.md) and the [Admin API](docs/admin-api.en.md).


### Release provenance and signatures

The bridge reports source identity with the CLI option --version --json and the
admin status/metrics API. The source_id is a source/build configuration label,
not a unique binary fingerprint. A local build can be dirty or unknown and its
metadata is self-reported, not proof of an official release. Packages carry
BUILD_PROVENANCE.json; the release-level RELEASE_PROVENANCE.json binds six
archive names to sizes and SHA-256 hashes. SHA256SUMS.txt remains compatible.

GitHub Actions can sign the exact release manifest bytes using Ed25519. Configure
WECOMORCA_RELEASE_SIGNING_KEY as a repository secret (private PKCS#8 PEM), and
WECOMORCA_RELEASE_SIGNING_PUBLIC_KEY as a repository variable (matching SPKI PEM).
Set WECOMORCA_RELEASE_SIGNING_REQUIRED=true to reject a release without signing.
Without configuration, releases are explicitly unsigned. Never include the
private key in the repository or packages.

To independently verify a downloaded asset, use the shipped Skill verifier
with Node.js 22 and Python, an expected tag, and a trusted public key acquired
separately from the release:

    python skills/wecom-orca/scripts/verify_release.py --asset <archive> --checksums SHA256SUMS.txt --manifest RELEASE_PROVENANCE.json --signature RELEASE_PROVENANCE.sig --public-key <trusted-public.pem> --tag v1.0.1

Use checksum-only mode for older or unsigned releases; the Sidecar automatic
download currently performs SHA-256 checks, not independent signature
verification. No activation, user tracking, or capability restrictions are
introduced by provenance.
