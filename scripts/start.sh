#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd -P)"
DAEMON=0; RESTART=0; STOP_TIMEOUT=90; START_TIMEOUT=30; CONFIG=""; ADMIN_FILE=""; BINARY=""
while [ $# -gt 0 ]; do
  case "$1" in
    --daemon) DAEMON=1;;
    --restart) RESTART=1;;
    --stop-timeout) STOP_TIMEOUT="${2:?missing stop timeout}"; shift;;
    --stop-timeout=*) STOP_TIMEOUT="${1#*=}";;
    --start-timeout) START_TIMEOUT="${2:?missing start timeout}"; shift;;
    --start-timeout=*) START_TIMEOUT="${1#*=}";;
    --config) CONFIG="${2:?missing config}"; shift;;
    --config=*) CONFIG="${1#*=}";;
    --admin-file) ADMIN_FILE="${2:?missing admin file}"; shift;;
    --admin-file=*) ADMIN_FILE="${1#*=}";;
    --bin) BINARY="${2:?missing binary}"; shift;;
    --bin=*) BINARY="${1#*=}";;
    -h|--help) echo "Usage: start.sh [--daemon|--restart] [--config path] [--admin-file path] [--bin path] [--stop-timeout seconds] [--start-timeout seconds]"; exit 0;;
    *) echo "Unknown argument: $1" >&2; exit 1;;
  esac
  shift
done
[[ "$STOP_TIMEOUT" =~ ^[1-9][0-9]*$ && "$START_TIMEOUT" =~ ^[1-9][0-9]*$ ]] || exit 1
case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*)
  args=(-StopTimeoutSec "$STOP_TIMEOUT" -StartTimeoutSec "$START_TIMEOUT")
  [ "$DAEMON" = 0 ] || args+=(-Daemon)
  [ "$RESTART" = 0 ] || args+=(-Restart)
  [ -z "$CONFIG" ] || args+=(-ConfigPath "$(cygpath -aw "$CONFIG")")
  [ -z "$ADMIN_FILE" ] || args+=(-AdminFile "$(cygpath -aw "$ADMIN_FILE")")
  [ -z "$BINARY" ] || args+=(-BinaryPath "$(cygpath -aw "$BINARY")")
  exec powershell.exe -NoProfile -ExecutionPolicy Bypass -File "$(cygpath -aw "$SCRIPT_DIR/start.ps1")" "${args[@]}"
esac
. "$SCRIPT_DIR/bridge-common.sh"
BIN=""
if [ -n "$BINARY" ]; then BIN="$(bridge_absolute "$BINARY")"
else
  for x in "$ROOT/wecom-orca-bridge" "$ROOT/target/release/wecom-orca-bridge" "$HOME/.wecom-orca-bridge/bin/wecom-orca-bridge"; do
    if [ -x "$x" ]; then BIN="$x"; break; fi
  done
fi
[ -x "$BIN" ] || { echo "Bridge binary missing; extract release or build source." >&2; exit 1; }
CFG="$(bridge_config_path "$ROOT" "$CONFIG")"
if [ ! -f "$CFG" ]; then cp "$ROOT/config.example.toml" "$CFG"; chmod 600 "$CFG"; fi
if [ "$RESTART" = 1 ]; then
  bash "$SCRIPT_DIR/stop.sh" --config "$CFG" --admin-file "$ADMIN_FILE" --timeout "$STOP_TIMEOUT" || exit $?
  DAEMON=1
fi
if bridge_find_discovery "$CFG" "$ADMIN_FILE" && bridge_metrics >/dev/null; then
  echo "Bridge already running (PID $BRIDGE_PID)."; exit 0
fi
if [ -n "$(bridge_processes)" ]; then
  echo "Another or unverified bridge process exists; refusing a second instance." >&2; exit 1
fi
DATA="$(dirname "$CFG")/data"
mkdir -p "$DATA"
cd "$(dirname "$CFG")"
if [ "$DAEMON" != 1 ]; then exec "$BIN" --config "$CFG"; fi
nohup "$BIN" --config "$CFG" --log-file "$DATA/bridge.log" >/dev/null 2>>"$DATA/bridge.err.log" &
pid=$!
echo "$pid" >"$DATA/bridge.pid"
i=0
while [ "$i" -lt "$((START_TIMEOUT*2))" ]; do
  if bridge_find_discovery "$CFG" "$ADMIN_FILE" && [ "$BRIDGE_PID" = "$pid" ] && bridge_metrics >/dev/null; then
    echo "Bridge ready (PID $pid, log $DATA/bridge.log)."; exit 0
  fi
  kill -0 "$pid" 2>/dev/null || break
  sleep 0.5; i=$((i+1))
done
echo "Bridge startup not verified; check $DATA/bridge.log. It was not forcibly stopped." >&2
exit 1
