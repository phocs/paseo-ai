#!/usr/bin/env bash
# Idempotent keepalive: every minute, start the supervisor if it is not running.
# Used because this box has no crontab and no systemd --user bus.
# Never prints secrets. Sources $STATE/env (mode 0600) if present.
set -u
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
STATE="${PASEO_STATE_DIR:-${PASEO_MONITOR_STATE_DIR:-/home/box/paseo-ai-state}}"
mkdir -p "$STATE"
if [[ -f "$STATE/env" ]]; then
  set -a
  # shellcheck disable=SC1091
  . "$STATE/env"
  set +a
fi
KEEP_PID="$STATE/keepalive.pid"
LOCK="$STATE/keepalive.lock"
SUP="$ROOT/scripts/supervise.sh"

is_alive() { [[ -f "$1" ]] && kill -0 "$(cat "$1" 2>/dev/null)" 2>/dev/null; }

case "${1:-}" in
  start)
    if is_alive "$KEEP_PID"; then echo "keepalive already running pid $(cat "$KEEP_PID")"; exit 0; fi
    nohup "$0" run >>"$STATE/keepalive.log" 2>&1 &
    echo $! > "$KEEP_PID"
    echo "keepalive pid $! state $STATE"
    ;;
  run)
    exec 9>"$LOCK"
    if ! flock -n 9; then exit 0; fi
    echo $$ > "$KEEP_PID"
    trap 'exit 0' TERM INT
    while true; do
      if ! is_alive "$STATE/supervisor.pid"; then
        echo "$(date -Iseconds) supervisor missing; starting" >>"$STATE/keepalive.log"
        "$SUP" start >>"$STATE/keepalive.log" 2>&1 || true
      fi
      sleep 60
    done
    ;;
  stop)
    if is_alive "$KEEP_PID"; then kill "$(cat "$KEEP_PID")" 2>/dev/null || true; fi
    rm -f "$KEEP_PID"
    echo "keepalive stopped"
    ;;
  status)
    if is_alive "$KEEP_PID"; then echo "keepalive running pid $(cat "$KEEP_PID")"; else echo "keepalive not running"; fi
    "$SUP" status
    ;;
  check)
    # one-shot (for a cron-style hook if one is added later)
    if ! is_alive "$STATE/supervisor.pid"; then "$SUP" start; fi
    ;;
  *) echo "usage: $0 start|stop|status|check|run" >&2; exit 64 ;;
esac
