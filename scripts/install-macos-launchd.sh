#!/usr/bin/env bash
#
# 安装 / 卸载 / 重启 / 查看 wecom-orca-bridge 的 macOS 开机自启（launchd 用户级 LaunchAgent）
#
# 用法：
#   bash scripts/install-macos-launchd.sh [install] [--dir <部署目录>] [--bin <二进制>]
#   bash scripts/install-macos-launchd.sh uninstall [--dir <部署目录>]
#   bash scripts/install-macos-launchd.sh restart
#   bash scripts/install-macos-launchd.sh status [--dir <部署目录>]
#   bash scripts/install-macos-launchd.sh --uninstall        # 兼容 --uninstall 写法
#
# 生成 ~/Library/LaunchAgents/com.stephentx0700.wecom-orca-bridge.plist 并加载：
# 登录后自动启动，崩溃或异常退出后自动拉起（ThrottleInterval=5）。
# 部署目录默认为脚本所在仓库根目录；若根目录下没有二进制而当前目录下有，则使用当前目录。
#
set -euo pipefail

LABEL="com.stephentx0700.wecom-orca-bridge"
PLIST="$HOME/Library/LaunchAgents/$LABEL.plist"
DOMAIN="gui/$(id -u)"
SERVICE="$DOMAIN/$LABEL"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
LAUNCH_PATH="/Applications/Orca.app/Contents/Resources/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"
export PATH="$LAUNCH_PATH:$PATH"
. "$SCRIPT_DIR/bridge-common.sh"

usage() {
  echo "用法: bash scripts/install-macos-launchd.sh [install|uninstall|restart|status] [--dir <部署目录>] [--bin <二进制>]"
  echo "  install     生成 LaunchAgent 并加载（默认动作，可重复执行）"
  echo "  uninstall   停止服务并删除 plist（也可用 --uninstall）"
  echo "  restart     重启服务（未加载时等同 install）"
  echo "  status      显示 launchd 状态、PID 与监听端口"
  echo "  --dir <目录>  部署目录（默认：脚本所在仓库根目录；其中应有 wecom-orca-bridge 与 config.toml）"
  echo "  --bin <路径>  指定二进制（默认：<部署目录>/wecom-orca-bridge）"
}

if [ "$(uname -s)" != "Darwin" ]; then
  echo "[错误] launchd 仅适用于 macOS；Linux 请用 bash scripts/install-systemd.sh。"
  exit 1
fi

ACTION="install"
DIR=""
BIN=""
while [ $# -gt 0 ]; do
  case "$1" in
    install|uninstall|restart|status) ACTION="$1" ;;
    --uninstall) ACTION="uninstall" ;;
    --install) ACTION="install" ;;
    --status) ACTION="status" ;;
    --restart) ACTION="restart" ;;
    --dir) [ $# -ge 2 ] || { echo "[错误] --dir 缺少参数"; exit 1; }; DIR="$2"; shift ;;
    --dir=*) DIR="${1#--dir=}" ;;
    --bin) [ $# -ge 2 ] || { echo "[错误] --bin 缺少参数"; exit 1; }; BIN="$2"; shift ;;
    --bin=*) BIN="${1#--bin=}" ;;
    -h|--help) usage; exit 0 ;;
    *) echo "[错误] 未知参数：$1"; usage; exit 1 ;;
  esac
  shift
done

abspath_dir() { (cd "$1" && pwd -P); }

if [ -z "$DIR" ] && [ -f "$PLIST" ]; then
  # 未指定 --dir 时，沿用已安装 plist 中记录的部署目录
  DIR="$(/usr/libexec/PlistBuddy -c 'Print :WorkingDirectory' "$PLIST" 2>/dev/null || true)"
  [ -d "$DIR" ] || DIR=""
fi
if [ -z "$DIR" ]; then
  if [ -x "$ROOT/wecom-orca-bridge" ]; then
    DIR="$ROOT"
  elif [ -x "$PWD/wecom-orca-bridge" ] && [ "$PWD" != "$ROOT" ]; then
    DIR="$PWD"
  else
    DIR="$ROOT"
  fi
fi
if [ ! -d "$DIR" ]; then
  echo "[错误] 部署目录不存在：$DIR"
  exit 1
fi
DIR="$(abspath_dir "$DIR")"
[ -n "$BIN" ] || BIN="$DIR/wecom-orca-bridge"

is_loaded() { launchctl print "$SERVICE" >/dev/null 2>&1; }

xml_escape() {
  printf '%s' "$1" | sed -e 's/&/\&amp;/g' -e 's/</\&lt;/g' -e 's/>/\&gt;/g' -e 's/"/\&quot;/g'
}

# 等待服务从 launchd 中完全卸载（bootout 是异步的）
wait_unloaded() {
  local i=0
  while is_loaded && [ $i -lt 180 ]; do sleep 0.5; i=$((i+1)); done
  ! is_loaded
}

bootout_if_loaded() {
  if is_loaded; then
    local configured_dir pid metrics
    configured_dir="$(/usr/libexec/PlistBuddy -c 'Print :WorkingDirectory' "$PLIST" 2>/dev/null || true)"
    [ "$configured_dir" = "$DIR" ] || { echo "LaunchAgent belongs to another directory." >&2; exit 1; }
    pid="$(service_pid)"
    if [ -n "$pid" ]; then
      bridge_find_discovery "$DIR/config.toml" "" && [ "$BRIDGE_PID" = "$pid" ] || { echo "Cannot verify LaunchAgent process." >&2; exit 1; }
      metrics="$(bridge_metrics)" || exit 1
      [ "$(printf '%s' "$metrics" | bridge_json in_flight_turns)" = 0 ] || { echo "Active turns; wait for idle before stopping." >&2; exit 1; }
    fi
    launchctl bootout "$SERVICE"

    if ! wait_unloaded; then
      echo "[错误] 无法卸载已加载的 $LABEL"
      exit 1
    fi
  fi
}

# 找出部署目录下正在运行、但不由 launchd 托管的 bridge 进程（例如 nohup / start.sh --daemon 启动的）
find_unmanaged() {
  local pid cwd exe
  for pid in $(pgrep -f 'wecom-orca-bridge' 2>/dev/null || true); do
    [ "$pid" = "$$" ] && continue
    exe="$(ps -o comm= -p "$pid" 2>/dev/null || true)"
    case "$exe" in *wecom-orca-bridge) ;; *) continue ;; esac
    cwd="$(lsof -a -p "$pid" -d cwd -Fn 2>/dev/null | sed -n 's/^n//p' | head -n 1)"
    if [ "$cwd" = "$DIR" ] || [ "$exe" = "$BIN" ]; then
      echo "$pid"
    fi
  done
}

# 优雅停止未托管的旧进程（SIGTERM，最多等 30 秒）
stop_unmanaged() {
  local pids metrics
  pids="$(find_unmanaged || true)"
  [ -n "$pids" ] || return 0
  bridge_find_discovery "$DIR/config.toml" "" || { echo "Cannot verify unmanaged process." >&2; exit 1; }
  [ "$pids" = "$BRIDGE_PID" ] || { echo "Unexpected multiple/unverified bridge processes." >&2; exit 1; }
  metrics="$(bridge_metrics)" || exit 1
  [ "$(printf '%s' "$metrics" | bridge_json in_flight_turns)" = 0 ] || { echo "Active turns; wait for idle." >&2; exit 1; }
  bash "$SCRIPT_DIR/stop.sh" --config "$DIR/config.toml" --timeout 90
}

service_pid() {
  launchctl print "$SERVICE" 2>/dev/null | awk '/^[[:space:]]*pid = / {print $3; exit}'
}

show_status() {
  echo "==> LaunchAgent：$LABEL"
  echo "    plist：$PLIST $([ -f "$PLIST" ] && echo '（存在）' || echo '（不存在）')"
  if ! is_loaded; then
    echo "    状态：未加载"
    local pids
    pids="$(find_unmanaged || true)"
    [ -n "$pids" ] && echo "    注意：检测到未托管的 bridge 进程：$(echo $pids)"
    return 1
  fi
  local state pid
  state="$(launchctl print "$SERVICE" 2>/dev/null | awk -F'= ' '/^[[:space:]]*state = / {print $2; exit}')"
  pid="$(service_pid)"
  echo "    状态：已加载，state = ${state:-unknown}"
  if [ -n "$pid" ]; then
    echo "    PID：$pid"
    echo "    运行路径：$(ps -o comm= -p "$pid" 2>/dev/null || echo '?')"
    local ports
    ports="$(lsof -nP -a -p "$pid" -iTCP -sTCP:LISTEN 2>/dev/null | awk 'NR>1 {print $9}' | sort -u | tr '\n' ' ')"
    echo "    监听端口：${ports:-（暂无）}"
  else
    echo "    PID：（未运行）"
    launchctl print "$SERVICE" 2>/dev/null | awk -F'= ' '/last exit code/ {print "    " $0}'
  fi
  if [ -f "$PLIST" ]; then
    echo "    日志：$(/usr/libexec/PlistBuddy -c 'Print :StandardOutPath' "$PLIST" 2>/dev/null || echo '?')"
  fi
}

case "$ACTION" in
  status)
    show_status
    exit $?
    ;;
  uninstall)
    echo "==> 卸载 $LABEL"
    bootout_if_loaded
    if [ -f "$PLIST" ]; then
      rm -f "$PLIST"
      echo "  - 已删除 $PLIST"
    else
      echo "  - plist 不存在，无需删除"
    fi
    echo "==> 已卸载开机自启（部署目录中的二进制、config.toml 与 data/ 均未改动）"
    exit 0
    ;;
  restart)
    if is_loaded; then
      echo "==> 重启 $LABEL"
      bootout_if_loaded
      # Reinstall/reload only after the exact old service has stopped.
    fi
    echo "==> 服务未加载，改为执行 install"
    ACTION="install"
    ;;
esac

# ---------------------------------------------------------------------------
# install
# ---------------------------------------------------------------------------
if [ ! -x "$BIN" ]; then
  echo "[错误] 未找到可执行文件：$BIN"
  echo "       请先部署：bash scripts/deploy-macos.sh --dir \"$DIR\""
  exit 1
fi
BIN_DIR="$(cd "$(dirname "$BIN")" && pwd -P)"
BIN="$BIN_DIR/$(basename "$BIN")"
CFG="$DIR/config.toml"
if [ ! -f "$CFG" ]; then
  if [ -f "$DIR/config.example.toml" ]; then
    cp "$DIR/config.example.toml" "$CFG"
    chmod 600 "$CFG"
    echo "==> 已生成 $CFG（来自 config.example.toml），首次启动会打开配置向导"
  elif [ -f "$ROOT/config.example.toml" ]; then
    cp "$ROOT/config.example.toml" "$CFG"
    chmod 600 "$CFG"
    echo "==> 已生成 $CFG（来自 config.example.toml），首次启动会打开配置向导"
  else
    echo "[警告] $CFG 不存在，bridge 启动时会进入首次配置向导。"
  fi
fi

mkdir -p "$DIR/data" "$HOME/Library/LaunchAgents"
LOG="$DIR/data/bridge.log"
LAUNCHD_LOG="$DIR/data/launchd.log"

echo "==> 安装 macOS 开机自启：$LABEL"
echo "  - 部署目录：$DIR"
echo "  - 二进制：  $BIN"

bootout_if_loaded
stop_unmanaged
if [ -n "$(bridge_processes)" ]; then echo "Another bridge process remains; refusing duplicate launch." >&2; exit 1; fi

E_LABEL="$(xml_escape "$LABEL")"
E_BIN="$(xml_escape "$BIN")"
E_CFG="$(xml_escape "$CFG")"
E_DIR="$(xml_escape "$DIR")"
E_LOG="$(xml_escape "$LOG")"
E_LAUNCHD_LOG="$(xml_escape "$LAUNCHD_LOG")"
E_PATH="$(xml_escape "$LAUNCH_PATH")"

TMP_PLIST="$PLIST.tmp.$$"
cat > "$TMP_PLIST" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>$E_LABEL</string>
    <key>ProgramArguments</key>
    <array>
        <string>$E_BIN</string>
        <string>--config</string>
        <string>$E_CFG</string>
        <string>--log-file</string>
        <string>$E_LOG</string>
    </array>
    <key>WorkingDirectory</key>
    <string>$E_DIR</string>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
    <key>ExitTimeOut</key>
    <integer>90</integer>
    <key>ThrottleInterval</key>
    <integer>5</integer>
    <key>ProcessType</key>
    <string>Background</string>
    <key>StandardOutPath</key>
    <string>$E_LAUNCHD_LOG</string>
    <key>StandardErrorPath</key>
    <string>$E_LAUNCHD_LOG</string>
    <key>EnvironmentVariables</key>
    <dict>
        <key>PATH</key>
        <string>$E_PATH</string>
    </dict>
</dict>
</plist>
EOF

if ! plutil -lint "$TMP_PLIST" >/dev/null; then
  echo "[错误] 生成的 plist 格式不合法"
  rm -f "$TMP_PLIST"
  exit 1
fi
mv -f "$TMP_PLIST" "$PLIST"
chmod 644 "$PLIST"
echo "  - 已生成 $PLIST"

launchctl enable "$SERVICE" >/dev/null 2>&1 || true
if ! launchctl bootstrap "$DOMAIN" "$PLIST"; then
  echo "[错误] launchctl bootstrap 失败"
  exit 1
fi


# 等待进程起来
i=0
verified=0
while [ $i -lt 60 ]; do
  pid="$(service_pid)"
  if [ -n "$pid" ] && bridge_find_discovery "$CFG" "" && [ "$BRIDGE_PID" = "$pid" ] && bridge_metrics >/dev/null; then verified=1; break; fi
  sleep 0.5; i=$((i+1))
done
[ "$verified" = 1 ] || { echo "LaunchAgent readiness not verified; inspect logs/status." >&2; exit 1; }

# 清理已失效的旧 pid 文件（launchd 托管后不再使用 data/bridge.pid）
PID_FILE="$DIR/data/bridge.pid"
if [ -f "$PID_FILE" ]; then
  old="$(tr -dc '0-9' < "$PID_FILE")"
  if [ -z "$old" ] || ! kill -0 "$old" 2>/dev/null; then
    rm -f "$PID_FILE"
    echo "  - 已清理失效的 $PID_FILE"
  fi
fi

echo ""
show_status || true
echo ""
echo "==> 完成 ✅ 登录后自动启动，异常退出后自动拉起。"
echo "常用命令："
echo "  查看状态：bash scripts/install-macos-launchd.sh status --dir \"$DIR\""
echo "  重启服务：bash scripts/install-macos-launchd.sh restart"
echo "  卸载自启：bash scripts/install-macos-launchd.sh uninstall"
echo "  查看日志：tail -f \"$LOG\""
