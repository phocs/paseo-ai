# paseo-scheduler

On-demand, self-managed **session** client for the paseo-agent box. It talks to a Paseo daemon
over a **single multiplexed WebSocket** (`wss://host/ws`), discovers chats once at session open,
subscribes only to chats it has **borrowed** (all chats are the user's), and routes events as urgent (wake) vs deferred (inbox).

Paseo does not offer one socket per chat. The equivalent is one `/ws` connection with a directory
subscription plus a per-chat timeline subscription for each borrowed chat.

## Session model (default)

There is **no always-on poller and no auto-start**. A session is opened when I start work:

```bash
node bin/scheduler.ts session open --once    # connect, discover, catch up, print table, detach
node bin/scheduler.ts session open           # attach until SCHEDULER_SESSION_TTL_MS (default 15 min)
node bin/scheduler.ts session close          # explicit detach
node bin/scheduler.ts session status
```

1. **Open** — a *fresh* SDK client is created. `connect()` has reconnect **disabled** and a hard
   deadline (`SCHEDULER_CONNECT_TIMEOUT_MS`, default 15s) covering DNS, TLS, HTTP/1.1 upgrade and
   the hello/`server_info` handshake. If that deadline fires, the socket is closed and the error is
   labelled `handshake: timed out after …ms`. (The SDK, when reconnect is left on, retries on
   handshake timeout and **never settles `connect()`** — that is the hang this avoids.)
2. **Discover once** — `fetch_agents` lists active (non-archived) chats into the registry (refresh +
   prune). This is a one-shot list call, not a continuous poll.
3. **Catch up borrowed chats** — timeline fetch only for chats with an active lease, resuming from the
   stored `(epoch, seq)` cursor (baseline = current tail on first sight, no replay).
4. **Subscribe** (when not `--once`) — `timeline.subscribe` on each borrowed chat, on the same socket.
   `lease borrow` / `lease release` during the session (any process) are picked up within ~0.5s.
   A borrowed chat is **not routed** until `lease activate <id> --reason ...` (or, with
   `lease borrow --auto-mention`, a new message addressed to the agent). A fresh borrow re-baselines at the
   current tail, so history before the borrow is never processed as actionable.
5. **Detach** — unsubscribe, close the socket, **release every lease**, write `stage=detached`. Auto-detach at TTL or
   `session close`. On a drop while attached, the stuck client is discarded and a **new** client is
   connected (exponential backoff); cursors are used to catch up, then we resubscribe.

`scripts/supervise.sh` is an **optional** wrapper around `session open`. It does not start on boot.

## Lease model (all chats are the user's)

**Every chat belongs to the user. None belongs to paseo-agent.** paseo-agent is only a
**borrower**:

- `node bin/scheduler.ts lease borrow <chatId> --reason "<why>" [--task <tag>]` marks a chat
  *in use by paseo-agent*. Only then may a session fetch its timeline, subscribe to it, or (in the
  client library) write to it. A reason is mandatory.
- `node bin/scheduler.ts lease release <chatId>` returns it to the user's pool and drops the
  subscription.
- Closing a session (explicit, `--once`, TTL, or fatal error) **auto-releases everything borrowed**
  (`releaseCause` = `session-closed` / `ttl` / `fatal`). A borrowed chat that disappears is released
  with `chat-removed`.
- Leases live in `state/leases.json` (source of truth, re-read on every access so other processes'
  borrow/release are seen); registry entries mirror them: `owner` (always `user`), `borrowedBy`
  (`paseo-agent` | null), `borrowedAt`, `releasedAt`, `reason`, `task`.
- Listings (`session open`, `chats`) show every chat as the user's, with an *in use by paseo-agent*
  flag. Chats not borrowed are shown from **list metadata only**; their timelines are never fetched.
- Borrowing a chat does **not** borrow its children. There is no "mine" list, no
  `SCHEDULER_MY_AGENT_IDS` (ignored if set) and no `agentbot_` prefix rule; the old watch list survives
  only as leases.
- `node bin/scheduler.ts migrate --from <old state dir> --borrowed id1,id2 --borrowed-at … --released-at …`
  converts an old mine/other registry (v1) into the lease model (registry v2 + historical leases).

## Router, inbox, wake

Unchanged: permission/error/finished-on-a-borrowed-chat/blocking mention → urgent (webhook or
`state/wake-fallback.jsonl`); the rest → deferred. All events go to `state/inbox.jsonl`.

## Credentials

| Variable | Meaning |
|---|---|
| `PASEO_API_URL` | `https://paseo.example.com` (or `ws(s)://host[:port][/ws]`) |
| `PASEO_API_PASSWORD` | daemon password; never printed, logged, or committed |

Read from the process environment or `~/.config/paseo-scheduler/env` (mode 600; override with
`PASEO_SCHEDULER_ENV_FILE`). Process env wins. Optional:
`SCHEDULER_SESSION_TTL_MS` (900000), `SCHEDULER_CONNECT_TIMEOUT_MS` (15000),
`SCHEDULER_RPC_TIMEOUT_MS` (15000), `PASEO_AGENT_WAKE_WEBHOOK_URL` / `_SECRET` / `_AUTH`.

## API used (read-only)

- Transport: `wss://host/ws` via `@getpaseo/client` 0.19.1. Auth: `Authorization: Bearer <password>`
  and the WS subprotocol `paseo.bearer.<password>`. HTTP/2 does not upgrade: the client uses HTTP/1.1
  (a plain HTTP/2 `GET /ws` returns 404; HTTP/1.1 `Upgrade: websocket` returns 101).
- `GET /api/health` is unauthenticated; `GET /api/status` is 401 without a password.
- RPCs: `agents.list` (discovery), `agents.ref(id).timeline.refetch` (catch-up),
  `agents.subscribe` + `timeline.subscribe` (live). Never prompts, archives, kills, or answers
  permissions.
- Each RPC has a hard timeout (`rpc:list_chats`, `rpc:timeline:<shortId>`).

## Hang diagnosis (unauthenticated probes)

Against `paseo.example.com`: DNS and TLS succeed; `/api/health` is 200 in ~0.6s; `/api/status`
is 401. `curl --http1.1` with `Upgrade: websocket` on `/ws` (no password) received **101 Switching
Protocols**, then no further HTTP body (the connection is now a WebSocket). A previous client that
left SDK reconnect enabled could sit in `connect()` forever if `server_info` never arrived after
that 101. The fix is: reconnect off for the initial connect, a hard handshake deadline, close on
timeout, a fresh client after any drop.

## Tests

```bash
npm test                 # unit + fixture tests; integration tests skip unless PASEO_IT_* is set
```
