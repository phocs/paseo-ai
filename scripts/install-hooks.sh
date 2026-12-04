#!/usr/bin/env bash
# Wire the tracked hooks/ directory as this clone's git hooksPath so the
# post-commit auto-push cannot be silently skipped. Idempotent.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
if ! git rev-parse --git-dir >/dev/null 2>&1; then
  echo "install-hooks: not a git repo; skipped" >&2
  exit 0
fi
if [[ ! -x "$ROOT/hooks/post-commit" ]]; then
  echo "install-hooks: missing executable hooks/post-commit" >&2
  exit 1
fi
git config core.hooksPath hooks
echo "install-hooks: core.hooksPath=$(git config --get core.hooksPath)"
