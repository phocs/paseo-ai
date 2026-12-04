#!/usr/bin/env bash
# Restart the read-only notification daemon (bin/daemon.ts) on crash.
# Idempotent: never starts a second supervisor or daemon.
# Never writes to a chat. Does not print secrets.
set -u
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
STATE="${PASEO_STATE_DIR:-${PASEO_MONITOR_STATE_DIR:-/home/box/paseo-ai-state}}"
mkdir -p "$STATE"
# Load box-local secrets if present (mode 0600, never committed).
if [[ -f "$STATE/env" ]]; then
  set -a
  # shellcheck disable=SC1091
  . "$STATE/env"
  set +a
fi
SUP_PID="$STATE/supervisor.pid"
DAEMON_PID="$STATE/daemon.pid"
LOCK="$STATE/supervisor.lock"

usage() { echo "usage: $0 start|stop|status|run" >&2; exit 64; }

is_alive() { [[ -f "$1" ]] && kill -0 "$(cat "$1" 2>/dev/null)" 2>/dev/null; }

case "${1:-}" in
  start)
    if is_alive "$SUP_PID"; then echo "supervisor already running pid $(cat "$SUP_PID")"; exit 0; fi
    nohup "$0" run >>"$STATE/supervisor.log" 2>&1 &
    echo $! > "$SUP_PID"
    echo "supervisor pid $! state $STATE"
    ;;
  run)
    exec 9>"$LOCK"
    if ! flock -n 9; then echo "supervisor lock held; another instance is running" >&2; exit 0; fi
    echo $$ > "$SUP_PID"
    stopping=0
    child=""
    trap 'stopping=1; if [[ -n "$child" ]]; then kill "$child" 2>/dev/null; wait "$child" 2>/dev/null; fi; exit 0' TERM INT
    while [[ "$stopping" -eq 0 ]]; do
      node "$ROOT/bin/daemon.ts" &
      child=$!
      echo "$child" > "$DAEMON_PID"
      wait "$child" || true
      if [[ "$stopping" -eq 1 ]]; then exit 0; fi
      echo "$(date -Iseconds) daemon exited; restarting in 2s" >>"$STATE/supervisor.log"
      sleep 2
    done
    ;;
  stop)
    if is_alive "$SUP_PID"; then kill "$(cat "$SUP_PID")" 2>/dev/null || true; fi
    if is_alive "$DAEMON_PID"; then kill "$(cat "$DAEMON_PID")" 2>/dev/null || true; fi
    for i in 1 2 3 4 5; do
      is_alive "$SUP_PID" || is_alive "$DAEMON_PID" || break
      sleep 1
    done
    if is_alive "$SUP_PID"; then kill -9 "$(cat "$SUP_PID")" 2>/dev/null || true; fi
    if is_alive "$DAEMON_PID"; then kill -9 "$(cat "$DAEMON_PID")" 2>/dev/null || true; fi
    rm -f "$SUP_PID" "$DAEMON_PID"
    echo "stopped"
    ;;
  status)
    if is_alive "$SUP_PID"; then echo "supervisor running pid $(cat "$SUP_PID")"; else echo "supervisor not running"; fi
    if is_alive "$DAEMON_PID"; then echo "daemon running pid $(cat "$DAEMON_PID")"; else echo "daemon not running"; fi
    echo "state $STATE"
    ;;
  *) usage ;;
esac
