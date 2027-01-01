#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd -P)"
TIMEOUT=90; FORCE=0; ADMIN_FILE=""; CONFIG=""
while [ $# -gt 0 ]; do
  case "$1" in
    --timeout) TIMEOUT="${2:?missing timeout}"; shift;;
    --timeout=*) TIMEOUT="${1#*=}";;
    --force) FORCE=1;;
    --admin-file) ADMIN_FILE="${2:?missing admin file}"; shift;;
    --admin-file=*) ADMIN_FILE="${1#*=}";;
    --config) CONFIG="${2:?missing config}"; shift;;
    --config=*) CONFIG="${1#*=}";;
    -h|--help) echo "Usage: stop.sh [--timeout seconds] [--config path] [--admin-file path] [--force]"; exit 0;;
    *) echo "Unknown argument: $1" >&2; exit 1;;
  esac
  shift
done
[[ "$TIMEOUT" =~ ^[1-9][0-9]*$ ]] || exit 1
case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*)
  args=(-TimeoutSec "$TIMEOUT")
  [ "$FORCE" = 0 ] || args+=(-Force)
  [ -z "$ADMIN_FILE" ] || args+=(-AdminFile "$(cygpath -aw "$ADMIN_FILE")")
  [ -z "$CONFIG" ] || args+=(-ConfigPath "$(cygpath -aw "$CONFIG")")
  exec powershell.exe -NoProfile -ExecutionPolicy Bypass -File "$(cygpath -aw "$SCRIPT_DIR/stop.ps1")" "${args[@]}"
esac
. "$SCRIPT_DIR/bridge-common.sh"
CFG="$(bridge_config_path "$ROOT" "$CONFIG")"
if ! bridge_find_discovery "$CFG" "$ADMIN_FILE"; then
  if [ -z "$(bridge_processes)" ]; then echo "No running bridge found."; exit 0; fi
  echo "No authenticated discovery for this config; nothing stopped." >&2; exit 1
fi
if ! bridge_metrics >/dev/null; then echo "Discovery did not verify same process PID; nothing stopped." >&2; exit 1; fi
pid="$BRIDGE_PID"; started="$BRIDGE_STARTED"
echo "Graceful shutdown: PID $pid ($CFG)"
if ! result="$(bridge_api POST /api/shutdown)" || [ "$(printf '%s' "$result" | bridge_json ok)" != true ]; then
  if ! bridge_exact_alive "$pid" "$started"; then exit 0; fi
  echo "Shutdown request failed." >&2
  [ "$FORCE" = 1 ] || exit 1
fi
i=0
while bridge_exact_alive "$pid" "$started" && [ "$i" -lt "$((TIMEOUT*2))" ]; do sleep 0.5; i=$((i+1)); done
if bridge_exact_alive "$pid" "$started"; then
  if [ "$FORCE" = 1 ]; then
    echo "Explicit forced stop of verified PID $pid, no graceful drain." >&2
    kill -KILL "$pid" || exit 2
    sleep 0.5
    if ! bridge_exact_alive "$pid" "$started"; then exit 0; fi
  fi
  echo "Bridge still running; upgrade aborted. Increase timeout." >&2; exit 2
fi
echo "Bridge process exited gracefully."
