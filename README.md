# paseo-ai

An efficient, **programmatic, agent-facing client for Paseo Server** (not a human UI). It lets an agent
(the paseo-agent bot) work with a Paseo daemon the way the Paseo desktop/web/mobile app does: list and
inspect chats (Paseo "agents"), create agents and workspaces, send prompts, answer permissions/questions,
and follow live **WebSocket event streams**, all inside an explicit **session**: connect only while working,
detach when done.

It wraps the official SDK [`@getpaseo/client`](https://www.npmjs.com/package/@getpaseo/client) 0.19.1
(source: [getpaseo/paseo](https://github.com/getpaseo/paseo), `packages/client`, tag `v0.19.1`) instead of
reimplementing the wire protocol.

## Principles

- **Session model.** `PaseoSession.open()` → work → `close()`. Idle and max-window timers auto-detach. No
  background connection exists outside a session.
- **Strict timeouts, stage-labelled errors.** Every step (dns, tcp, tls, connect/hello, auth, request,
  subscribe, close) has a budget; failures are `PaseoStageError` with `.stage` and `.retryable`.
- **All chats are the user's; paseo-agent only borrows.** A chat must be explicitly *borrowed*
  (`borrow(chatId, reason)`) before its timeline is read, its events are subscribed, or anything is written
  to it; `release(chatId)` gives it back, and closing a session (or its TTL) releases everything.
  Listings show every chat as the user's with an *in use by paseo-agent* flag.
- **Borrow ≠ act: context window + explicit activation.** `borrow()` fetches a bounded recent-context
  window (`contextWindow`, default 20) and returns it as **context only** (`context: true, actionable: false`;
  never routed as urgent/deferred). Prior history is never processed as actionable. The agent chooses when to
  start receiving notifications with `activate(chatId, { reason, from? })`; until then new items are delivered
  as visible context with `actionable: false`, and the scheduler routes nothing for that chat. Opt-in
  auto-activation triggers: `autoActivate: { onMention: true }` (a new message addressed to the agent) and
  `{ onOwnPromptFinish: true }` (the finish of a prompt sent in this session). Re-borrowing after a release
  resets everything (new context window, not activated). Chats created by the session are activated from
  their start (work the agent assigned).

  ```ts
  const { context } = await s.borrow(chatId, "review the plan", { contextWindow: 10, autoActivate: { onMention: true } });
  // ...read context, decide...
  await s.activate(chatId, { reason: "taking over the review" });
  s.subscribe(chatId, (e) => { if (e.actionable) handle(e); });
  ```

- **Watchdog (zero-downtime monitoring).** `SessionWatchdog` keeps a wanted session alive: if the
  WebSocket drops, or no event and no successful ping/RPC heartbeat arrives for 30s (idle chats emit
  no events, so liveness is a ping, not traffic), it tears the client down and reconnects with
  exponential backoff and jitter (cap 60s, 15s per-attempt timeout, unlimited retries while wanted).
  It adopts existing leases (activation is preserved), re-subscribes from the last cursor, and never
  treats prior history as actionable. Repeated non-network failures (the same exception three times)
  are logged as a `fault` with stack and retried with a fresh client. Structured JSON lines go to
  `~/.local/state/paseo-ai/watchdog.log` (or `PASEO_WATCHDOG_LOG`); secrets are never logged.
  A read-only monitor lives at `bin/monitor.ts` / `scripts/supervise.sh` (restart on crash; never
  writes to a chat). The socket reader only enqueues (bounded, non-blocking); a consumer writes the
  inbox. Actionable events are also written as one compact JSON line each to
  `inbox.summary.jsonl` (agent, kind, first sentence ≤140 characters, cursor) so a consumer can scan
  quickly and open the full inbox entry on demand. `paseo-ai wait --agent <id> --timeout <s>` blocks
  on the inbox with `fs.watch` (not a poll) until the next actionable event after the consumer cursor,
  prints compact JSON (agentId, kind, time, first 300 characters), and exits 0 — or 2 on timeout — so
  a parent agent is woken by the process finishing, typically in under 2s.
- **Persistent notification daemon (primary).** `bin/daemon.ts` holds long-lived WebSocket
  subscriptions for every chat listed in a config file (`$PASEO_STATE_DIR/config.json`, not
  committed). The watchdog keeps the session alive. The socket reader only enqueues; a consumer
  loop appends one event at a time to a durable JSONL queue (`$PASEO_STATE_DIR/events.jsonl`)
  with receive timestamp, chatId, kind, and a short summary. Actionable events (agent/assistant
  message, finished turn, attention) are marked ready; each ready append also touches
  `ready.signal`. **Surface events with `paseo-ai queue wait`** (fs.watch on the queue /
  `ready.signal`, not a poll) so a posted chat message is delivered in under ~2s. Also available:
  `queue drain`, `queue peek`, `queue stats`. Polling `drain` in a loop is the wrong path and
  caused multi-second latency. `scripts/supervise.sh` restarts the daemon on crash (one instance
  only). `scripts/keepalive.sh` is a one-minute idempotent check of the supervisor pidfile for
  hosts without cron or systemd --user. The legacy inbox `wait` command remains as an optional
  helper.


  Lease fields: `borrowedAt`, `contextWindow`, `contextCursor`, `activatedAt`, `activationCursor`,
  `activationReason`, `autoActivate`, `reason`, `task`, `releasedAt`.
- **Read-only by default.** Write-capable methods exist but refuse unless the session was opened with
  `allowWrites: true` *and* the target chat is currently borrowed.
- **Secrets stay secret.** The password is read from the environment, held in a closure, sent only in the
  hello/handshake, and redacted from every error. It is never logged or committed.

## Layout

```
src/client/      agent-facing client library (session, config, errors, timeouts, events, guards)
src/scheduler/   imported paseo-scheduler phase 1: discovery, registry, addressing, poller, router
bin/paseo-ai.ts     CLI (`queue drain|peek|stats`; optional `wait`)
bin/daemon.ts      persistent read-only notification daemon (durable queue)
bin/monitor.ts     earlier read-only monitor (superseded by bin/daemon.ts)
bin/scheduler.ts scheduler CLI (session open|close|status, chats, lease borrow|release|list, migrate, inbox)
scripts/         scheduler supervisor
test/client/     client unit + integration tests
test/scheduler/  scheduler tests (fixtures-based; integration needs a throwaway daemon)
docs/            design notes, API surface, scheduler README
hooks/           tracked git hooks (post-commit auto-push); core.hooksPath
CONTRIBUTING.md  hard auto-push rule and how to install hooks
```

## Configuration

| Env var | Meaning |
| --- | --- |
| `PASEO_API_URL` | daemon address: `https://host`, `http://host:6767`, `wss://host/ws` or `host[:port]` |
| `PASEO_API_PASSWORD` | daemon password (`daemon.auth.password`); **never commit it** |

Env files, `state/` and anything secret are git-ignored.

The public repo is <https://github.com/phocs/paseo-ai>. **Every completed change on `main` is
committed and auto-pushed immediately** — there is no manual approval step. The tracked hook
`hooks/post-commit` (installed via `core.hooksPath` by `scripts/install-hooks.sh` / `npm prepare`)
runs a non-force `git push origin HEAD:main` over HTTPS using `PASEO_AI_DEPLOY_KEY`. The hook never
prints or stores that value; `origin` must stay a clean URL (`https://github.com/phocs/paseo-ai.git`).
If the variable is unset or the push fails, the hook warns on stderr, appends a redacted line to
`.git/auto-push.log`, and exits 0 so the commit is not blocked. `npm test` fails if the hook file is
missing. See [CONTRIBUTING.md](./CONTRIBUTING.md).

## Tests

```bash
npm test                 # unit tests (no network)
npm run test:client      # client only; integration tests start a throwaway local daemon on 127.0.0.1
```

Integration tests only ever talk to a throwaway `@getpaseo/server` started on `127.0.0.1` with its own
`PASEO_HOME` and password, and stop it afterwards. Never point tests at a real server.

## Status

- Imported the scheduler from `paseo-scheduler` commit `c7af162` (session-based live WebSocket
  subscriptions with hard handshake/RPC timeouts, discovery, registry, addressing, ownership, poller,
  router). First import was `91a01d9`. Then converted from mine/other ownership to the **lease model**
  (see `docs/scheduler.md`).
- Client library: scaffolding (config, errors, timeouts) — session, read API and event subscriptions in
  progress.
- Public repo: https://github.com/phocs/paseo-ai (`main`). Tracked `hooks/post-commit` auto-pushes every `main` commit (see Configuration / CONTRIBUTING).
