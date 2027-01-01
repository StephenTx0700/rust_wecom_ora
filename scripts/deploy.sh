#!/usr/bin/env bash
#
# wecom-orca-bridge 一键部署（bridge + plugin）—— macOS / Linux（含 Windows Git Bash）
#
# 用法：
#   bash scripts/deploy.sh            # 编译 bridge + 安装 plugin
#   bash scripts/deploy.sh --skip-plugin   # 只编译 bridge，跳过 plugin
#   bash scripts/deploy.sh --restart      # 升级：先独立编译 → 空闲时优雅停止 → 替换 → 后台启动
#
# 升级铁律：不要用 kill -9 / pkill 强杀运行中的桥接（会丢在途回复、留孤儿气泡、
# 跳过 admin.json 清理）。一律用 scripts/stop.sh（POST /api/shutdown，
# token 取自 data/admin.json），或直接用 --restart 由脚本完成。
#
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

SKIP_PLUGIN=0
APPROVE=""
START=0
RESTART=0
STOP_TIMEOUT=90
START_TIMEOUT=30
CONFIG=""
ADMIN_FILE=""
while [ $# -gt 0 ]; do
  case "$1" in
    --skip-plugin) SKIP_PLUGIN=1 ;;
    --approve) [ $# -ge 2 ] || { echo "[错误] --approve 缺少参数"; exit 1; }; APPROVE="$2"; shift ;;
    --approve=*) APPROVE="${1#--approve=}" ;;
    --start) START=1 ;;
    --restart) RESTART=1 ;;
    --stop-timeout) [ $# -ge 2 ] || { echo "[错误] --stop-timeout 缺少参数"; exit 1; }; STOP_TIMEOUT="$2"; shift ;;
    --stop-timeout=*) STOP_TIMEOUT="${1#--stop-timeout=}" ;;
    --config) CONFIG="${2:?missing config}"; shift;;
    --config=*) CONFIG="${1#*=}";;
    --admin-file) ADMIN_FILE="${2:?missing admin file}"; shift;;
    --admin-file=*) ADMIN_FILE="${1#*=}";;
    --start-timeout) START_TIMEOUT="${2:?missing startup timeout}"; shift;;
    --start-timeout=*) START_TIMEOUT="${1#*=}";;
    -h|--help)
      echo "用法: bash scripts/deploy.sh [--skip-plugin] [--approve <指纹>] [--start] [--restart] [--stop-timeout <秒>]"
      echo "  --skip-plugin      只编译 bridge，跳过 Orca 插件安装"
      echo "  --approve <指纹>   Orca 返回 approval_required 时传入指纹确认安装"
      echo "  --start            部署后自动后台启动 bridge（常驻，PID 写入 data/bridge.pid）"
      echo "  --restart          升级用：先独立编译，空闲时优雅停止，再原子替换并启动"
      echo "  --stop-timeout     优雅停止的最长等待秒数（默认 90）"
      exit 0 ;;
    *)
      echo "[错误] 未知参数：$1"
      exit 1 ;;
  esac
  shift
done

OS="$(uname -s)"
echo "==> wecom-orca-bridge 一键部署（系统：$OS）"

case "$OS" in MINGW*|MSYS*|CYGWIN*)
  args=(-StopTimeoutSec "$STOP_TIMEOUT" -StartTimeoutSec "$START_TIMEOUT")
  [ "$SKIP_PLUGIN" = 0 ] || args+=(-SkipPlugin)
  [ "$START" = 0 ] || args+=(-Start)
  [ "$RESTART" = 0 ] || args+=(-Restart)
  [ -z "$APPROVE" ] || args+=(-Approve "$APPROVE")
  [ -z "$CONFIG" ] || args+=(-ConfigPath "$(cygpath -aw "$CONFIG")")
  [ -z "$ADMIN_FILE" ] || args+=(-AdminFile "$(cygpath -aw "$ADMIN_FILE")")
  exec powershell.exe -NoProfile -ExecutionPolicy Bypass -File "$(cygpath -aw "$ROOT/scripts/deploy.ps1")" "${args[@]}"
esac
[ -f "$ROOT/Cargo.toml" ] || { echo "Source checkout required; release packages use start.sh." >&2; exit 1; }
. "$ROOT/scripts/bridge-common.sh"
CFG="$(bridge_config_path "$ROOT" "$CONFIG")"

# ---------------------------------------------------------------------------
# 1. 检查 Rust 工具链
# ---------------------------------------------------------------------------
if ! command -v cargo >/dev/null 2>&1; then
  echo "[错误] 未检测到 cargo，请先安装 Rust：https://rustup.rs"
  echo "       安装后重新运行本脚本。"
  exit 1
fi
echo "  - cargo: $(cargo --version 2>/dev/null || echo '?')"

# ---------------------------------------------------------------------------
# 2. 检查 C 编译器（rusqlite bundled SQLite 需要）
# ---------------------------------------------------------------------------
if ! command -v cc >/dev/null 2>&1 && ! command -v gcc >/dev/null 2>&1 && ! command -v clang >/dev/null 2>&1; then
  echo "[错误] 未检测到 C 编译器。"
  case "$OS" in
    Darwin)
      echo "       macOS 请执行：xcode-select --install" ;;
    Linux)
      echo "       Debian/Ubuntu：sudo apt install -y build-essential pkg-config"
      echo "       Fedora/RHEL ：sudo dnf groupinstall -y \"Development Tools\"" ;;
    *)
      echo "       请先安装 gcc / clang 后再运行本脚本。" ;;
  esac
  exit 1
fi

# ---------------------------------------------------------------------------
# 3. 编译 bridge（默认版，不含 --features gui，严格按 Cargo.lock）
# ---------------------------------------------------------------------------
BUILD_DIR="$ROOT/target/deploy"
echo "Building candidate into $BUILD_DIR; old executable untouched."
cargo build --release --locked --target-dir "$BUILD_DIR"
CANDIDATE="$BUILD_DIR/release/wecom-orca-bridge"
[ -x "$CANDIDATE" ] || { echo "Candidate missing." >&2; exit 1; }
HASH="$(bridge_hash "$CANDIDATE")"
BIN="$ROOT/target/release/wecom-orca-bridge"
BACKUP="$BIN.previous"
mkdir -p "$(dirname "$BIN")"
STAGE="$(mktemp "$BIN.stage.XXXXXX")"
trap 'rm -f -- "$STAGE"' EXIT
cp "$CANDIDATE" "$STAGE"
chmod 755 "$STAGE"
[ "$(bridge_hash "$STAGE")" = "$HASH" ] || { echo "Candidate staging hash mismatch." >&2; exit 1; }
if [ ! -f "$CFG" ]; then cp "$ROOT/config.example.toml" "$CFG"; chmod 600 "$CFG"; fi
if [ "$RESTART" = 1 ]; then
  if bridge_find_discovery "$CFG" "$ADMIN_FILE"; then
    metrics="$(bridge_metrics)" || { echo "Idle state unavailable; old bridge untouched." >&2; exit 1; }
    inflight="$(printf '%s' "$metrics" | bridge_json in_flight_turns)"
    [ "$inflight" = 0 ] || { echo "Active work; wait for idle, candidate retained." >&2; exit 1; }
  fi
  bash "$ROOT/scripts/stop.sh" --config "$CFG" --admin-file "$ADMIN_FILE" --timeout "$STOP_TIMEOUT"
  START=1
fi
if [ -n "$(bridge_processes)" ]; then echo "Bridge still running; candidate retained, installed binary unchanged." >&2; exit 1; fi
if [ -f "$BIN" ]; then cp -p "$BIN" "$BACKUP.tmp"; mv -f "$BACKUP.tmp" "$BACKUP"; fi
mv -f "$STAGE" "$BIN"
[ "$(bridge_hash "$BIN")" = "$HASH" ] || { echo "Installed hash mismatch; do not start." >&2; exit 1; }
echo "Installed candidate SHA256 $HASH (backup: $BACKUP)."

# ---------------------------------------------------------------------------
# 5. 安装 Orca 插件面板
# ---------------------------------------------------------------------------
if [ "$SKIP_PLUGIN" = "1" ]; then
  echo "==> 跳过插件安装（--skip-plugin）"
else
  if command -v orca >/dev/null 2>&1; then
    echo "==> 安装 Orca 插件面板 ..."
    set +e
    if [ -n "$APPROVE" ]; then
      PLUGIN_OUT="$(orca plugin install "$ROOT/orca-plugin" --approve "$APPROVE" --json 2>&1)"
    else
      PLUGIN_OUT="$(orca plugin install "$ROOT/orca-plugin" --json 2>&1)"
    fi
    PLUGIN_RC=$?
    set -e
    if [ $PLUGIN_RC -eq 0 ]; then
      echo "  - 插件已安装（如需打开：orca plugin open stephentx0700.wecom-orca-bridge --panel wecom-bridge）"
    elif [ $PLUGIN_RC -eq 3 ]; then
      FP="$(printf '%s' "$PLUGIN_OUT" | grep -o 'sha256-[A-Za-z0-9+/=_-]*' | head -n 1 || true)"
      echo "  - Orca 要求确认插件授权（approval_required），未改动已安装插件。"
      if [ -n "$FP" ]; then
        echo "    确认后重跑：bash scripts/deploy.sh --approve $FP"
      else
        printf '%s\n' "$PLUGIN_OUT" | sed 's/^/    /'
      fi
    else
      echo "  - 插件安装失败（退出码 $PLUGIN_RC），可在 Orca 桌面端 Settings → Plugins 手动添加目录：$ROOT/orca-plugin"
      printf '%s\n' "$PLUGIN_OUT" | sed 's/^/    /'
    fi
  else
    echo "==> 未检测到 orca CLI，跳过插件安装。"
    echo "    可在 Orca 桌面端 Settings → Plugins 手动添加目录：$ROOT/orca-plugin"
  fi
fi

# ---------------------------------------------------------------------------
# 6. （可选）后台常驻启动 bridge
# ---------------------------------------------------------------------------
if [ "$START" = 1 ]; then
  if ! bash "$ROOT/scripts/start.sh" --daemon --bin "$BIN" --config "$CFG" --admin-file "$ADMIN_FILE" --start-timeout "$START_TIMEOUT"; then
    if [ -z "$(bridge_processes)" ] && [ -f "$BACKUP" ]; then
      cp -p "$BIN" "$BIN.failed"
      mv -f "$BACKUP" "$BIN"
      echo "Previous binary restored, not started; failed candidate retained at $BIN.failed." >&2
    fi
    echo "Startup not verified; no database/config rollback was performed." >&2; exit 1
  fi
fi

# ---------------------------------------------------------------------------
# 7. 完成提示
# ---------------------------------------------------------------------------
echo ""
echo "==> 部署完成 ✅"
echo ""
if [ "$START" != "1" ]; then
  echo "启动桥接服务："
  echo "  $BIN $ROOT/config.toml"
fi
echo "停止后台 bridge（优雅，排空在途回复）："
echo "  bash scripts/stop.sh        # 读 data/admin.json → POST /api/shutdown（X-Admin-Token）"
echo "  禁止 kill -9 / pkill：会丢在途回复并在企微留下孤儿气泡"
echo "一键升级：bash scripts/deploy.sh --restart   # 独立编译 → 空闲时优雅停止 → 替换 → 后台启动"
echo "查看日志：tail -f data/bridge.log"
echo ""
echo "首次启动会弹出配置向导（扫码绑定企微机器人 + 探测 Orca）。"
echo "插件面板打开：orca plugin open stephentx0700.wecom-orca-bridge --panel wecom-bridge"
echo "面板内已支持 Sidecar 启停/重启、一键 Doctor 自检（含远端 SSH/IPv6/权限）与脱敏诊断导出。"
