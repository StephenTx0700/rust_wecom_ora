# Shared native Unix discovery. Never route admin token to a non-loopback endpoint.
bridge_absolute() {
  local dir
  dir="$(cd "$(dirname "$1")" && pwd -P)" || return 1
  printf '%s/%s\n' "$dir" "$(basename "$1")"
}
bridge_config_path() {
  if [ -n "$2" ]; then bridge_absolute "$2"
  elif [ -f "$1/config.toml" ] || [ ! -f "$HOME/.wecom-orca-bridge/config.toml" ]; then
    printf '%s/config.toml\n' "$1"
  else bridge_absolute "$HOME/.wecom-orca-bridge/config.toml"; fi
}
bridge_json() {
  if command -v python3 >/dev/null 2>&1; then
    python3 -c 'import json,sys; o=json.load(sys.stdin); v=o.get(sys.argv[1]); print(str(v).lower() if isinstance(v,bool) else v if isinstance(v,(str,int)) else "")' "$1"
  elif command -v jq >/dev/null 2>&1; then jq -r --arg key "$1" '.[$key] // empty'
  else return 1; fi
}
bridge_pid_name() {
  local pid="$1" exe
  [[ "$pid" =~ ^[1-9][0-9]*$ ]] || return 1
  kill -0 "$pid" 2>/dev/null || return 1
  if [ -d /proc ]; then exe="$(readlink "/proc/$pid/exe" 2>/dev/null || true)"
  else exe="$(ps -p "$pid" -o comm= 2>/dev/null || true)"; fi
  case "$exe" in */wecom-orca-bridge|wecom-orca-bridge|*/wecom-orca-bridge-*|wecom-orca-bridge-*|*/wecom-orca-bridge' (deleted)') return 0;; esac
  return 1
}
bridge_processes() {
  local pid
  for pid in $(pgrep -f 'wecom-orca-bridge' 2>/dev/null || true); do
    if bridge_pid_name "$pid"; then printf '%s\n' "$pid"; fi
  done
}
bridge_start_identity() { ps -p "$1" -o lstart= 2>/dev/null || true; }
bridge_exact_alive() {
  bridge_pid_name "$1" && [ "$(bridge_start_identity "$1")" = "$2" ]
}
bridge_hash() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | awk '{print $1}'
  elif command -v shasum >/dev/null 2>&1; then shasum -a 256 "$1" | awk '{print $1}'
  else return 1; fi
}
bridge_find_discovery() {
  local cfg="$1" override="$2" file configured raw
  local candidates=()
  if [ -n "$override" ]; then candidates+=("$override")
  else candidates+=("$(dirname "$cfg")/data/admin.json" "$HOME/.wecom-orca-bridge/admin.json"); fi
  BRIDGE_PID=; BRIDGE_URL=; BRIDGE_TOKEN=; BRIDGE_SHA=; BRIDGE_STARTED=
  for file in "${candidates[@]}"; do
    [ -f "$file" ] || continue
    raw="$(cat "$file")"
    configured="$(printf '%s' "$raw" | bridge_json config_path 2>/dev/null || true)"
    [ -n "$configured" ] || continue
    [ "$(bridge_absolute "$configured" 2>/dev/null || true)" = "$cfg" ] || continue
    BRIDGE_PID="$(printf '%s' "$raw" | bridge_json pid 2>/dev/null || true)"
    BRIDGE_URL="$(printf '%s' "$raw" | bridge_json url 2>/dev/null || true)"
    BRIDGE_TOKEN="$(printf '%s' "$raw" | bridge_json token 2>/dev/null || true)"
    BRIDGE_SHA="$(printf '%s' "$raw" | bridge_json git_sha 2>/dev/null || true)"
    [[ "$BRIDGE_URL" =~ ^http://(127\.0\.0\.1|localhost|\[::1\]):[0-9]+/?$ ]] || continue
    [ -n "$BRIDGE_TOKEN" ] && bridge_pid_name "$BRIDGE_PID" || continue
    BRIDGE_URL="${BRIDGE_URL%/}"
    BRIDGE_STARTED="$(bridge_start_identity "$BRIDGE_PID")"
    [ -n "$BRIDGE_STARTED" ] || continue
    return 0
  done
  return 1
}
bridge_api() {
  [[ "$BRIDGE_TOKEN" =~ ^[A-Za-z0-9._~-]+$ ]] || return 1
  printf 'header = "X-Admin-Token: %s"\n' "$BRIDGE_TOKEN" |
    curl -fsS --max-time 15 --noproxy '*' --config - -X "$1" "$BRIDGE_URL$2"
}
bridge_metrics() {
  local raw pid ok sha
  raw="$(bridge_api GET /api/metrics)" || return 1
  pid="$(printf '%s' "$raw" | bridge_json pid)"
  ok="$(printf '%s' "$raw" | bridge_json ok)"
  sha="$(printf '%s' "$raw" | bridge_json git_sha)"
  [ "$pid" = "$BRIDGE_PID" ] && [ "$ok" = true ] || return 1
  [ -z "$BRIDGE_SHA" ] || [ "$sha" = "$BRIDGE_SHA" ] || return 1
  printf '%s\n' "$raw"
}
