# Contributing to paseo-ai

## Hard rule: every completed change is committed and pushed immediately

There is **no manual approval step** for pushing to `phocs/paseo-ai`.

1. Work on `main` (or merge to `main` before you finish).
2. Commit with a clear message.
3. The tracked `hooks/post-commit` hook **auto-pushes** `HEAD:main` to `origin` over HTTPS using `PASEO_AI_DEPLOY_KEY`. It never force-pushes. If the key is unset or the push fails, the hook warns, logs a redacted line to `.git/auto-push.log`, and exits 0 so the commit is kept.

### Making the hook un-skippable

- The hook lives in the **tracked** `hooks/` directory (not only `.git/hooks`).
- `scripts/install-hooks.sh` (also run from `npm prepare` / `npm install`) sets:

  ```bash
  git config core.hooksPath hooks
  ```

  so Git always runs the tracked hook.
- `npm test` includes `test/client/hooks.test.ts`, which **fails** if `hooks/post-commit` is missing, not executable, or lacks the auto-push logic.

After cloning, run `npm install` (or `npm run hooks:install`) once so `core.hooksPath` points at `hooks/`.

### Environment

| Var | Required for | Notes |
| --- | --- | --- |
| `PASEO_AI_DEPLOY_KEY` | auto-push | GitHub token/PAT with push access; never commit it |
| `PASEO_API_URL` / `PASEO_API_PASSWORD` | daemon | see README |

## Notification path

Prefer `paseo-ai queue wait` over polling `queue drain`. The daemon appends to `events.jsonl` and touches `ready.signal`; `queue wait` uses `fs.watch` so a posted chat message surfaces in under ~2s.
