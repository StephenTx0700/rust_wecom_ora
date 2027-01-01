#!/usr/bin/env bash
#
# wecom-orca-bridge macOS 一键部署（源码编译 / 预编译二进制均可）+ launchd 开机自启
#
# 用法：
#   bash scripts/deploy-macos.sh --dir <部署目录> [选项]
#
# 选项：
#   --dir <目录>        部署目录（默认：当前目录）。二进制安装为 <目录>/wecom-orca-bridge
#   --skip-build        不编译，直接使用已有的 target/release/wecom-orca-bridge
#   --bin <路径>        使用指定的预编译二进制（隐含 --skip-build）
#   --plugin            同步 orca-plugin/ 到部署目录，并通过 orca plugin install 更新插件
#   --approve <指纹>    插件首次更换来源路径需要确认时，带上 Orca 给出的指纹
#   --no-launchd        只替换二进制，不安装 / 不重启 launchd 开机自启
#   --no-start          部署后保持停止，不启动服务
#
# 会保留部署目录中的 config.toml、config.toml.bak*、data/（数据库、日志）等用户数据。
#
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
LABEL="com.stephentx0700.wecom-orca-bridge"
SERVICE="gui/$(id -u)/$LABEL"
export PATH="/Applications/Orca.app/Contents/Resources/bin:/opt/homebrew/bin:/usr/local/bin:$HOME/.cargo/bin:$PATH"

usage() {
  sed -n '3,17p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

if [ "$(uname -s)" != "Darwin" ]; then
  echo "[错误] 本脚本仅适用于 macOS；Linux 请用 bash scripts/deploy.sh，Windows 请用 scripts\\deploy.ps1。"
  exit 1
fi

DIR=""
SKIP_BUILD=0
BIN_SRC=""
PLUGIN=0
APPROVE=""
LAUNCHD=1
START=1
while [ $# -gt 0 ]; do
  case "$1" in
    --dir) [ $# -ge 2 ] || { echo "[错误] --dir 缺少参数"; exit 1; }; DIR="$2"; shift ;;
    --dir=*) DIR="${1#--dir=}" ;;
    --skip-build) SKIP_BUILD=1 ;;
    --bin) [ $# -ge 2 ] || { echo "[错误] --bin 缺少参数"; exit 1; }; BIN_SRC="$2"; SKIP_BUILD=1; shift ;;
    --bin=*) BIN_SRC="${1#--bin=}"; SKIP_BUILD=1 ;;
    --plugin) PLUGIN=1 ;;
    --skip-plugin) PLUGIN=0 ;;
    --approve) [ $# -ge 2 ] || { echo "[错误] --approve 缺少参数"; exit 1; }; APPROVE="$2"; PLUGIN=1; shift ;;
    --approve=*) APPROVE="${1#--approve=}"; PLUGIN=1 ;;
    --no-launchd) LAUNCHD=0 ;;
    --launchd) LAUNCHD=1 ;;
    --no-start) START=0 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "[错误] 未知参数：$1"; usage; exit 1 ;;
  esac
  shift
done

[ -n "$DIR" ] || DIR="$PWD"
mkdir -p "$DIR"
DIR="$(cd "$DIR" && pwd -P)"
DEST="$DIR/wecom-orca-bridge"

echo "==> wecom-orca-bridge macOS 一键部署"
echo "  - 源码仓库：$ROOT"
echo "  - 部署目录：$DIR"

# ---------------------------------------------------------------------------
# 1. 取得二进制（源码编译或预编译）
# ---------------------------------------------------------------------------
if [ -n "$BIN_SRC" ]; then
  [ -f "$BIN_SRC" ] || { echo "[错误] 指定的二进制不存在：$BIN_SRC"; exit 1; }
elif [ "$SKIP_BUILD" = "1" ]; then
  BIN_SRC="$ROOT/target/release/wecom-orca-bridge"
  [ -f "$BIN_SRC" ] || { echo "[错误] 未找到 $BIN_SRC，请去掉 --skip-build 先编译，或用 --bin <路径> 指定。"; exit 1; }
else
  if ! command -v cargo >/dev/null 2>&1 && [ -f "$HOME/.cargo/env" ]; then
    . "$HOME/.cargo/env"
  fi
  if ! command -v cargo >/dev/null 2>&1; then
    echo "[错误] 未检测到 cargo，请先安装 Rust：https://rustup.rs"
    echo "       若使用预编译二进制，可加 --skip-build 或 --bin <路径>。"
    exit 1
  fi
  if ! command -v cc >/dev/null 2>&1 && ! command -v clang >/dev/null 2>&1; then
    echo "[错误] 未检测到 C 编译器，请执行：xcode-select --install"
    exit 1
  fi
  echo "==> 编译候选二进制（不覆盖在运行的版本）..."
  (cd "$ROOT" && cargo build --release --locked --target-dir "$ROOT/target/deploy")
  BIN_SRC="$ROOT/target/deploy/release/wecom-orca-bridge"
fi
BIN_SRC="$(cd "$(dirname "$BIN_SRC")" && pwd -P)/$(basename "$BIN_SRC")"
echo "  - 二进制来源：$BIN_SRC"
. "$SCRIPT_DIR/bridge-common.sh"
STAGE="$(mktemp "$DIR/.bridge.stage.XXXXXX")"
trap 'rm -f -- "$STAGE"' EXIT
cp "$BIN_SRC" "$STAGE"
chmod 755 "$STAGE"
HASH="$(bridge_hash "$BIN_SRC")"
[ "$(bridge_hash "$STAGE")" = "$HASH" ] || { echo "Candidate hash mismatch." >&2; exit 1; }


# ---------------------------------------------------------------------------
# 2. 准备部署目录（不覆盖已有配置）
# ---------------------------------------------------------------------------
mkdir -p "$DIR/data"
if [ ! -f "$DIR/config.toml" ]; then
  if [ -f "$ROOT/config.example.toml" ]; then
    cp "$ROOT/config.example.toml" "$DIR/config.toml"
    chmod 600 "$DIR/config.toml"
    echo "==> 已生成 $DIR/config.toml（来自 config.example.toml），首次启动会打开配置向导"
  fi
elif [ "$DIR" != "$ROOT" ] && [ ! -f "$DIR/config.example.toml" ] && [ -f "$ROOT/config.example.toml" ]; then
  cp "$ROOT/config.example.toml" "$DIR/config.example.toml"
fi

# ---------------------------------------------------------------------------
# 3. 停止正在运行的旧进程 / launchd 服务
# ---------------------------------------------------------------------------
WAS_LOADED=0
if launchctl print "$SERVICE" >/dev/null 2>&1; then
  WAS_LOADED=1
  PLIST="$HOME/Library/LaunchAgents/$LABEL.plist"
  configured_dir="$(/usr/libexec/PlistBuddy -c 'Print :WorkingDirectory' "$PLIST" 2>/dev/null || true)"
  [ "$configured_dir" = "$DIR" ] || { echo "Existing LaunchAgent belongs to another deployment; refusing upgrade." >&2; exit 1; }
  svc_pid="$(launchctl print "$SERVICE" | awk '/^[[:space:]]*pid = / {print $3; exit}')"
  if [ -n "$svc_pid" ]; then
    bridge_find_discovery "$DIR/config.toml" "" && [ "$BRIDGE_PID" = "$svc_pid" ] || { echo "Unable to verify running LaunchAgent identity." >&2; exit 1; }
    metrics="$(bridge_metrics)" || exit 1
    [ "$(printf '%s' "$metrics" | bridge_json in_flight_turns)" = 0 ] || { echo "Active turns; wait for idle." >&2; exit 1; }
  fi
  echo "==> Stop verified idle LaunchAgent $LABEL ..."
  launchctl bootout "$SERVICE"
  i=0
  while launchctl print "$SERVICE" >/dev/null 2>&1 && [ $i -lt 180 ]; do sleep 0.5; i=$((i+1)); done
  if launchctl print "$SERVICE" >/dev/null 2>&1; then echo "LaunchAgent failed to unload; upgrade aborted." >&2; exit 1; fi
fi

find_running() {
  local pid cwd exe
  for pid in $(pgrep -f 'wecom-orca-bridge' 2>/dev/null || true); do
    [ "$pid" = "$$" ] && continue
    exe="$(ps -o comm= -p "$pid" 2>/dev/null || true)"
    case "$exe" in *wecom-orca-bridge) ;; *) continue ;; esac
    cwd="$(lsof -a -p "$pid" -d cwd -Fn 2>/dev/null | sed -n 's/^n//p' | head -n 1)"
    if [ "$cwd" = "$DIR" ] || [ "$exe" = "$DEST" ]; then
      echo "$pid"
    fi
  done
}

PIDS="$(find_running || true)"
WAS_RUNNING="$WAS_LOADED"
if [ -n "$PIDS" ]; then
  WAS_RUNNING=1
  bridge_find_discovery "$DIR/config.toml" "" || { echo "Cannot verify unmanaged process identity." >&2; exit 1; }
  [ "$(printf '%s' "$PIDS" | wc -w | tr -d ' ')" = 1 ] && [ "$PIDS" = "$BRIDGE_PID" ] || { echo "Unexpected multiple/unverified processes." >&2; exit 1; }
  metrics="$(bridge_metrics)" || exit 1
  [ "$(printf '%s' "$metrics" | bridge_json in_flight_turns)" = 0 ] || { echo "Active turns; wait for idle." >&2; exit 1; }
  bash "$SCRIPT_DIR/stop.sh" --config "$DIR/config.toml" --timeout 90
fi
if [ -n "$(bridge_processes)" ]; then echo "Bridge still running; binary untouched." >&2; exit 1; fi

# ---------------------------------------------------------------------------
# 4. 原子替换二进制，并清理无用的旧二进制副本
# ---------------------------------------------------------------------------
if [ "$BIN_SRC" != "$DEST" ]; then
  if [ -f "$DEST" ]; then cp -p "$DEST" "$DEST.previous.tmp"; mv -f "$DEST.previous.tmp" "$DEST.previous"; fi
  mv -f "$STAGE" "$DEST"
fi
[ "$(bridge_hash "$DEST")" = "$HASH" ] || { echo "Installed hash mismatch; do not start." >&2; exit 1; }
echo "Installed SHA256 $HASH (previous binary retained if present)."

# ---------------------------------------------------------------------------
# 5. （可选）同步并更新 Orca 插件
# ---------------------------------------------------------------------------
if [ "$PLUGIN" = "1" ]; then
  SRC_PLUGIN="$ROOT/orca-plugin"
  if [ ! -d "$SRC_PLUGIN" ]; then
    echo "[警告] 未找到 $SRC_PLUGIN，跳过插件更新。"
  else
    INSTALL_PLUGIN_DIR="$SRC_PLUGIN"
    if [ "$DIR" != "$ROOT" ]; then
      mkdir -p "$DIR/orca-plugin"
      for f in "$SRC_PLUGIN"/*; do
        [ -f "$f" ] && cp "$f" "$DIR/orca-plugin/"
      done
      INSTALL_PLUGIN_DIR="$DIR/orca-plugin"
      echo "==> 已同步插件文件到 $DIR/orca-plugin"
    fi
    if command -v orca >/dev/null 2>&1; then
      echo "==> 通过 orca plugin install 更新插件（来源：$INSTALL_PLUGIN_DIR）..."
      set +e
      if [ -n "$APPROVE" ]; then
        OUT="$(orca plugin install "$INSTALL_PLUGIN_DIR" --approve "$APPROVE" --json 2>&1)"
      else
        OUT="$(orca plugin install "$INSTALL_PLUGIN_DIR" --json 2>&1)"
      fi
      RC=$?
      set -e
      if [ $RC -eq 0 ]; then
        echo "  - 插件已更新（如面板已打开，切走再点回即可加载新版）"
      elif [ $RC -eq 3 ]; then
        echo "  - Orca 要求确认插件授权（approval_required），已安装的插件未被改动。"
        FP="$(printf '%s' "$OUT" | grep -o 'sha256-[A-Za-z0-9+/=_-]*' | head -n 1 || true)"
        if [ -n "$FP" ]; then
          echo "    确认后重跑：bash scripts/deploy-macos.sh --dir \"$DIR\" --skip-build --plugin --approve $FP"
        else
          echo "    请查看下面的输出，按提示带 --approve <指纹> 重跑："
          printf '%s\n' "$OUT" | sed 's/^/    /'
        fi
      else
        echo "  - 插件更新失败（退出码 $RC），已安装的插件保持原状。输出："
        printf '%s\n' "$OUT" | sed 's/^/    /'
      fi
    else
      echo "==> 未检测到 orca CLI，跳过插件安装。可在 Orca 桌面端 Settings → Plugins 手动添加：$INSTALL_PLUGIN_DIR"
    fi
  fi
else
  echo "==> 未更新 Orca 插件（如需更新请加 --plugin；不要直接覆盖 Orca 已安装插件目录里的文件）"
fi

# ---------------------------------------------------------------------------
# 6. 安装 / 重启 launchd 开机自启
# ---------------------------------------------------------------------------
if [ "$LAUNCHD" = "1" ]; then
  if [ "$START" = "1" ]; then
    if ! bash "$SCRIPT_DIR/install-macos-launchd.sh" install --dir "$DIR" --bin "$DEST"; then
      echo "LaunchAgent startup not verified; prior binary retained at $DEST.previous. No DB/config rollback." >&2
      exit 1
    fi
  else
    echo "==> --no-start：跳过启动 launchd 服务"
    if [ "$WAS_LOADED" = "1" ]; then
      echo "    [警告] 部署前已卸载正在运行的 launchd 服务，且 --no-start 不会重新启动它。"
      echo "    [警告] 服务当前处于停止状态。需要启动时执行："
      echo "           bash scripts/install-macos-launchd.sh install --dir \"$DIR\""
    else
      echo "    注意：--no-start 未启动服务。需要启动时执行："
      echo "           bash scripts/install-macos-launchd.sh install --dir \"$DIR\""
    fi
  fi
else
  echo "==> 已跳过 launchd（--no-launchd）"
  if [ "$WAS_LOADED" = "1" ]; then
    echo "    注意：原先由 launchd 托管的服务已停止且未重新加载。"
  fi
  if [ "$START" = "1" ] && [ "$WAS_RUNNING" = "1" ]; then
    bash "$SCRIPT_DIR/start.sh" --daemon --bin "$DEST" --config "$DIR/config.toml"
    echo "  - 已按原方式后台重新启动（PID $(cat "$DIR/data/bridge.pid")）"
  fi
  echo "    稍后启用开机自启：bash scripts/install-macos-launchd.sh install --dir \"$DIR\""
fi

echo ""
echo "==> 部署完成 ✅"
echo "  查看状态：bash scripts/install-macos-launchd.sh status --dir \"$DIR\""
echo "  重启服务：bash scripts/install-macos-launchd.sh restart"
echo "  查看日志：tail -f \"$DIR/data/bridge.log\""
