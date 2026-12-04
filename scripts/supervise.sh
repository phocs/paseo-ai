#!/usr/bin/env bash
# Restart the read-only monitor (bin/monitor.ts) on crash. Not started at boot unless invoked.
# Requires PASEO_API_URL, PASEO_API_PASSWORD, PASEO_MONITOR_CHAT_ID in the environment.
# Never writes to a chat. Does not print secrets.
set -u
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
STATE="${PASEO_MONITOR_STATE_DIR:-$HOME/.local/state/paseo-ai}"
mkdir -p "$STATE"
SUP_PID="$STATE/supervisor.pid"
MON_PID="$STATE/monitor.pid"

usage() { echo "usage: $0 start|stop|status|run" >&2; exit 64; }

is_alive() { [[ -f "$1" ]] && kill -0 "$(cat "$1")" 2>/dev/null; }

case "${1:-}" in
  start)
    if is_alive "$SUP_PID"; then echo "supervisor already running pid $(cat "$SUP_PID")"; exit 0; fi
    nohup "$0" run >>"$STATE/supervisor.log" 2>&1 &
    echo $! > "$SUP_PID"
    echo "supervisor pid $! state $STATE"
    ;;
  run)
    stopping=0
    child=""
    trap 'stopping=1; if [[ -n "$child" ]]; then kill "$child" 2>/dev/null; wait "$child" 2>/dev/null; fi; exit 0' TERM INT
    while [[ "$stopping" -eq 0 ]]; do
      node "$ROOT/bin/monitor.ts" &
      child=$!
      echo "$child" > "$MON_PID"
      wait "$child" || true
      if [[ "$stopping" -eq 1 ]]; then exit 0; fi
      echo "$(date -Iseconds) monitor exited; restarting in 2s" >>"$STATE/supervisor.log"
      sleep 2
    done
    ;;
  stop)
    if is_alive "$SUP_PID"; then kill "$(cat "$SUP_PID")" 2>/dev/null || true; fi
    if is_alive "$MON_PID"; then kill "$(cat "$MON_PID")" 2>/dev/null || true; fi
    # wait up to ~5s
    for i in 1 2 3 4 5; do
      is_alive "$SUP_PID" || is_alive "$MON_PID" || break
      sleep 1
    done
    if is_alive "$SUP_PID"; then kill -9 "$(cat "$SUP_PID")" 2>/dev/null || true; fi
    if is_alive "$MON_PID"; then kill -9 "$(cat "$MON_PID")" 2>/dev/null || true; fi
    rm -f "$SUP_PID" "$MON_PID"
    echo "stopped"
    ;;
  status)
    if is_alive "$SUP_PID"; then echo "supervisor running pid $(cat "$SUP_PID")"; else echo "supervisor not running"; fi
    if is_alive "$MON_PID"; then echo "monitor running pid $(cat "$MON_PID")"; else echo "monitor not running"; fi
    echo "state $STATE"
    ;;
  *) usage ;;
esac
