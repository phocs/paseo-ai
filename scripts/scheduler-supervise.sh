#!/usr/bin/env bash
# OPTIONAL. The default model is an on-demand session:
#   node bin/scheduler.ts session open --once     # one discovery + detach
#   node bin/scheduler.ts session open            # attach until SCHEDULER_SESSION_TTL_MS or session close
# This script is only for wrapping `session open` if you explicitly want a restarter.
# It does NOT auto-start on boot and will not start unless invoked.
set -u
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
STATE="${SCHEDULER_STATE_DIR:-$ROOT/state}"
mkdir -p "$STATE"
echo "note: supervisor is optional; prefer: node $ROOT/bin/scheduler.ts session open" >&2
case "${1:-}" in
  start)
    echo "starting a bounded session (not an always-on poller)"
    exec node "$ROOT/bin/scheduler.ts" session open "${@:2}" ;;
  stop) exec node "$ROOT/bin/scheduler.ts" session close ;;
  status) exec node "$ROOT/bin/scheduler.ts" session status ;;
  *) echo "usage: $0 start|stop|status   (optional wrapper around session open/close)"; exit 64 ;;
esac
