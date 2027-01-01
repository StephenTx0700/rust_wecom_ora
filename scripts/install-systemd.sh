#!/usr/bin/env bash
#
# 安装 / 卸载 wecom-orca-bridge 的 systemd 开机自启服务
#
# 用法：
#   bash scripts/install-systemd.sh                 # 用户级服务（推荐，配合 loginctl enable-linger 实现开机自启）
#   sudo bash scripts/install-systemd.sh --system   # 系统级服务
#   bash scripts/install-systemd.sh --uninstall     # 卸载用户级服务
#   sudo bash scripts/install-systemd.sh --system --uninstall
#
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TEMPLATE="$ROOT/scripts/wecom-orca-bridge.service"
BIN="$ROOT/wecom-orca-bridge"
[ -f "$BIN" ] || BIN="$ROOT/wecom-orca-bridge.exe"
[ -f "$BIN" ] || BIN="$ROOT/target/release/wecom-orca-bridge"
[ -f "$BIN" ] || BIN="$BIN.exe"
SERVICE_NAME="wecom-orca-bridge"
. "$ROOT/scripts/bridge-common.sh"

SYSTEM_MODE=0
UNINSTALL=0
for arg in "$@"; do
  case "$arg" in
    --system) SYSTEM_MODE=1 ;;
    --uninstall) UNINSTALL=1 ;;
    -h|--help)
      echo "用法: bash scripts/install-systemd.sh [--system] [--uninstall]"
      echo "  --system      安装为系统级服务（写入 /etc/systemd/system，需 sudo）"
      echo "  --uninstall   卸载对应级别的服务"
      exit 0 ;;
    *) echo "Unknown option: $arg" >&2; exit 1;;
  esac
done

if [ "$(uname -s)" != "Linux" ]; then
  echo "[错误] systemd 仅适用于 Linux；macOS 请用 launchd，Windows 请用 NSSM/任务计划。"
  exit 1
fi

if [ ! -f "$TEMPLATE" ]; then
  echo "[错误] 未找到模板：$TEMPLATE"
  exit 1
fi
if [ "$UNINSTALL" != "1" ] && [ ! -f "$BIN" ]; then
  echo "[错误] 未找到二进制 $BIN。请先运行：bash scripts/deploy.sh"
  exit 1
fi

# ---------------------------------------------------------------------------
# 确定运行用户 / UID / 家目录
# ---------------------------------------------------------------------------
if [ "$SYSTEM_MODE" = "1" ]; then
  if [ "$(id -u)" -ne 0 ]; then
    echo "[错误] 系统级安装需要 root 权限，请用 sudo 运行："
    echo "       sudo bash scripts/install-systemd.sh --system"
    exit 1
  fi
  RUN_USER="${SUDO_USER:-$(id -un)}"
  RUN_UID="$(id -u "$RUN_USER")"
  RUN_HOME="$(getent passwd "$RUN_USER" | cut -d: -f6)"
else
  RUN_USER="$(id -un)"
  RUN_UID="$(id -u)"
  RUN_HOME="$HOME"
fi

# ---------------------------------------------------------------------------
# 组装 PATH（优先纳入 orca CLI 所在目录与 ~/.local/bin）
# ---------------------------------------------------------------------------
ORCA_BIN="$(command -v orca 2>/dev/null || true)"
if [ -z "$ORCA_BIN" ] && [ -x "$RUN_HOME/.local/bin/orca" ]; then
  ORCA_BIN="$RUN_HOME/.local/bin/orca"
fi
ORCA_DIR=""
if [ -n "$ORCA_BIN" ]; then ORCA_DIR="$(dirname "$ORCA_BIN")"; fi
PATH_EXTRA="$RUN_HOME/.local/bin"
[ -n "$ORCA_DIR" ] && PATH_EXTRA="$ORCA_DIR:$PATH_EXTRA"
FULL_PATH="$PATH_EXTRA:/usr/local/bin:/usr/bin:/bin"

# ---------------------------------------------------------------------------
# 安装 / 卸载目标
# ---------------------------------------------------------------------------
if [ "$SYSTEM_MODE" = "1" ]; then
  UNIT_DIR="/etc/systemd/system"
  UNIT_FILE="$UNIT_DIR/$SERVICE_NAME.service"
  SYSCTL=(systemctl)
  WANTED_BY="multi-user.target"
else
  UNIT_DIR="$RUN_HOME/.config/systemd/user"
  UNIT_FILE="$UNIT_DIR/$SERVICE_NAME.service"
  SYSCTL=(systemctl --user)
  WANTED_BY="default.target"
fi

# Stop only the idle, verified instance belonging to this checkout.
stop_existing_service() {
  local pid working metrics
  working="$("${SYSCTL[@]}" show "$SERVICE_NAME" -p WorkingDirectory --value 2>/dev/null || true)"
  if [ -n "$working" ] && [ "$working" != "$ROOT" ]; then echo "Existing service belongs to another checkout." >&2; exit 1; fi
  pid="$("${SYSCTL[@]}" show "$SERVICE_NAME" -p MainPID --value 2>/dev/null || true)"
  if [ -n "$pid" ] && [ "$pid" != 0 ]; then
    [ "$working" = "$ROOT" ] || { echo "Cannot verify service working directory." >&2; exit 1; }
    bridge_find_discovery "$ROOT/config.toml" "" && [ "$BRIDGE_PID" = "$pid" ] || { echo "Cannot verify systemd service identity." >&2; exit 1; }
    metrics="$(bridge_metrics)" || exit 1
    [ "$(printf '%s' "$metrics" | bridge_json in_flight_turns)" = 0 ] || { echo "Active turns; wait for idle before stopping." >&2; exit 1; }
    "${SYSCTL[@]}" stop "$SERVICE_NAME"
    if bridge_pid_name "$pid"; then echo "Old service still running." >&2; exit 1; fi
  fi
}
# ---------------------------------------------------------------------------
# 卸载
# ---------------------------------------------------------------------------
if [ "$UNINSTALL" = "1" ]; then
  echo "==> 卸载 $SERVICE_NAME（$([ "$SYSTEM_MODE" = "1" ] && echo 系统级 || echo 用户级)）"
  stop_existing_service
  "${SYSCTL[@]}" disable "$SERVICE_NAME"
  rm -f "$UNIT_FILE"
  "${SYSCTL[@]}" daemon-reload
  echo "    已移除 $UNIT_FILE"
  exit 0
fi

# ---------------------------------------------------------------------------
# 生成 unit（替换占位符；用户级去掉 User= 行并改 WantedBy）
# ---------------------------------------------------------------------------
sed_escape() {
  printf '%s' "$1" | sed -e 's/[\\|&]/\\&/g'
}

for value in "$ROOT" "$BIN" "$FULL_PATH"; do
  case "$value" in *'%'*|*'$'*|*'"'*) echo "Unsupported characters in systemd path." >&2; exit 1;; esac
done
ESC_ROOT="$(sed_escape "$ROOT")"
ESC_BIN="$(sed_escape "$BIN")"
ESC_USER="$(sed_escape "$RUN_USER")"
ESC_UID="$(sed_escape "$RUN_UID")"
ESC_PATH="$(sed_escape "$FULL_PATH")"
ESC_WANTED_BY="$(sed_escape "$WANTED_BY")"

mkdir -p "$UNIT_DIR"
TMP_UNIT="$UNIT_FILE.tmp.$$"
trap 'rm -f -- "$TMP_UNIT"' EXIT
if [ "$SYSTEM_MODE" = "1" ]; then
  sed -e "s|__ROOT__|$ESC_ROOT|g" \
      -e "s|__BIN__|$ESC_BIN|g" \
      -e "s|__USER__|$ESC_USER|g" \
      -e "s|__UID__|$ESC_UID|g" \
      -e "s|__PATH__|$ESC_PATH|g" \
      "$TEMPLATE" > "$TMP_UNIT"
else
  sed -e "s|__ROOT__|$ESC_ROOT|g" \
      -e "s|__BIN__|$ESC_BIN|g" \
      -e "s|__USER__|$ESC_USER|g" \
      -e "s|__UID__|$ESC_UID|g" \
      -e "s|__PATH__|$ESC_PATH|g" \
      -e '/^User=/d' \
      -e "s|WantedBy=multi-user.target|WantedBy=$ESC_WANTED_BY|" \
      "$TEMPLATE" > "$TMP_UNIT"
fi
stop_existing_service
if [ -n "$(bridge_processes)" ]; then echo "Another bridge process is running; refusing install." >&2; exit 1; fi
if [ -f "$UNIT_FILE" ]; then cp -p "$UNIT_FILE" "$UNIT_FILE.previous"; fi
mv -f "$TMP_UNIT" "$UNIT_FILE"
echo "==> 已生成 $UNIT_FILE"

# ---------------------------------------------------------------------------
# 加载并启用
# ---------------------------------------------------------------------------
"${SYSCTL[@]}" daemon-reload
"${SYSCTL[@]}" enable "$SERVICE_NAME" >/dev/null
"${SYSCTL[@]}" start "$SERVICE_NAME"
verified=0
for ((i=0;i<60;i++)); do
  pid="$("${SYSCTL[@]}" show "$SERVICE_NAME" -p MainPID --value)"
  if [ -n "$pid" ] && [ "$pid" != 0 ] && bridge_find_discovery "$ROOT/config.toml" "" && [ "$BRIDGE_PID" = "$pid" ] && bridge_metrics >/dev/null; then verified=1; break; fi
  sleep 0.5
done
[ "$verified" = 1 ] || { echo "systemd readiness not verified; inspect journalctl." >&2; exit 1; }

echo ""
echo "==> 完成 ✅ 服务名：$SERVICE_NAME（$([ "$SYSTEM_MODE" = "1" ] && echo 系统级 || echo 用户级)）"
echo ""
echo "常用命令："
if [ "$SYSTEM_MODE" = "1" ]; then
  echo "  查看状态：systemctl status $SERVICE_NAME"
  echo "  查看日志：journalctl -u $SERVICE_NAME -f"
  echo "  停止服务：systemctl stop $SERVICE_NAME"
else
  echo "  查看状态：systemctl --user status $SERVICE_NAME"
  echo "  查看日志：journalctl --user -u $SERVICE_NAME -f"
  echo "  停止服务：systemctl --user stop $SERVICE_NAME"
  echo ""
  echo "⚠ 用户级服务默认只在「你登录期间」运行；若要「未登录也开机自启」，请执行："
  echo "    sudo loginctl enable-linger $RUN_USER"
fi
echo ""
if [ -n "$ORCA_BIN" ]; then
  echo "已纳入 orca CLI：$ORCA_BIN"
else
  echo "[提示] 未在 PATH 中探测到 orca CLI；若使用 orchestration 后端，请先安装 Orca 并把其目录加入 PATH。"
fi
echo "[提示] 若需 bridge 访问 Orca 桌面端，请在 $UNIT_FILE 中取消 DISPLAY/DBUS 注释并填入实际值。"
