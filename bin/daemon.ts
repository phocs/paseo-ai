#!/usr/bin/env node
/**
 * Persistent, read-only notification daemon.
 * Long-lived WebSocket subscriptions for every chat in the state-dir config file,
 * kept alive by SessionWatchdog. Incoming events are pushed onto a bounded
 * in-memory queue (never blocking the socket reader) and a single consumer
 * appends them one at a time to the durable JSONL queue.
 *
 * NEVER opened with allowWrites; this file must not call sendMessage or any write method.
 */
import { appendFileSync, existsSync, mkdirSync, readFileSync, watch, writeFileSync } from "node:fs";
import { join } from "node:path";
import { configFromEnv } from "../src/client/config.ts";
import { PaseoSession } from "../src/client/session.ts";
import { LeaseBook } from "../src/core/leases.ts";
import { EventQueue } from "../src/client/queue.ts";
import { SessionWatchdog } from "../src/client/watchdog.ts";
import { DEFAULT_STATE_DIR, DurableQueue, loadDaemonConfig, type MonitorChatConfig } from "../src/client/durable-queue.ts";
import { summarizeEvent } from "../src/client/summary.ts";
import type { ChatEvent } from "../src/client/events.ts";

function die(msg: string, code = 64): never {
  console.error(msg);
  process.exit(code);
}

const stateDir = (process.env.PASEO_STATE_DIR ?? process.env.PASEO_MONITOR_STATE_DIR ?? DEFAULT_STATE_DIR).trim();
const configPath = process.env.PASEO_DAEMON_CONFIG ?? join(stateDir, "config.json");
const pidPath = join(stateDir, "daemon.pid");
const logFile = process.env.PASEO_WATCHDOG_LOG ?? join(stateDir, "watchdog.log");
const reasonDefault = process.env.PASEO_MONITOR_REASON ?? "read-only notification daemon";
const contextWindow = Math.max(0, Number.parseInt(process.env.PASEO_MONITOR_CONTEXT_WINDOW ?? "20", 10) || 20);

mkdirSync(stateDir, { recursive: true });

// Idempotent single instance: refuse to start if another daemon pid is alive.
if (existsSync(pidPath)) {
  const prev = Number.parseInt(readFileSync(pidPath, "utf8").trim(), 10);
  if (Number.isFinite(prev)) {
    try {
      process.kill(prev, 0);
      die(`daemon already running pid ${prev}`, 1);
    } catch { /* stale pidfile */ }
  }
}
writeFileSync(pidPath, String(process.pid));

const cfg = configFromEnv();
const leases = new LeaseBook(join(stateDir, "leases.json"));
const durable = new DurableQueue(stateDir);
const mem = new EventQueue<ChatEvent>(4096, (n, ev) => {
  appendFileSync(join(stateDir, "queue-drops.jsonl"), JSON.stringify({ at: new Date().toISOString(), dropped: n, chatId: ev.chatId, kind: ev.kind }) + "\n");
});

const following = new Set<string>();

const watchdog = new SessionWatchdog({
  open: () =>
    PaseoSession.open({
      config: cfg,
      allowWrites: false,
      idleMs: 0,
      maxMs: 0,
      reconnect: { enabled: false, giveUpAfterMs: 0 },
      leases,
      timeouts: { connect: 15_000, request: 15_000, subscribe: 15_000 },
      diagnoseOnFailure: true,
    }),
  staleMs: Number.parseInt(process.env.PASEO_WATCHDOG_STALE_MS ?? "30000", 10) || 30_000,
  attemptTimeoutMs: 15_000,
  pingIntervalMs: Number.parseInt(process.env.PASEO_WATCHDOG_PING_MS ?? "10000", 10) || 10_000,
  logFile,
  secrets: () => [cfg.password()],
});

async function consume(): Promise<void> {
  for (;;) {
    const ev = await mem.pull();
    durable.append(ev);
  }
}
void consume();

async function followChat(spec: MonitorChatConfig): Promise<void> {
  const chatId = spec.id;
  if (following.has(chatId)) return;
  const session = await watchdog.whenOpen(30_000);
  if (session.allowWrites) die("refusing to run: session is not read-only", 1);
  const { context } = await session.borrow(chatId, spec.reason ?? reasonDefault, { contextWindow });
  const contextPath = join(stateDir, "context.jsonl");
  const at = new Date().toISOString();
  appendFileSync(contextPath, context.map((e) => JSON.stringify({ at, type: "context", chatId, ...summarizeEvent(e, at) }) + "\n").join(""));
  const resume = durable.lastCursorFor(chatId);
  const activated = await session.activate(chatId, {
    reason: resume ? "resume after stored queue cursor" : "monitor new items from now on",
    from: resume ?? undefined,
  });
  following.add(chatId);
  const sub = watchdog.follow(chatId, (ev) => mem.push(ev), { cursor: resume ?? activated.activationCursor });
  if (sub) await sub.ready;
  console.log(JSON.stringify({
    ok: true,
    event: "following",
    pid: process.pid,
    chatId,
    allowWrites: false,
    contextItems: context.length,
    resume,
    activatedAt: activated.activatedAt,
    activationCursor: activated.activationCursor,
    queue: durable.eventsPath,
  }));
}

function readConfig(): MonitorChatConfig[] {
  if (!existsSync(configPath)) return [];
  try { return loadDaemonConfig(configPath).chats; }
  catch (e) { console.error(`daemon: config ${configPath}: ${String((e as any)?.message ?? e)}`); return []; }
}

async function syncConfig(): Promise<void> {
  for (const spec of readConfig()) {
    try { await followChat(spec); }
    catch (e) { console.error(`daemon: failed to follow ${spec.id.slice(0, 8)}: ${String((e as any)?.message ?? e)}`); }
  }
}

let stopping = false;
async function shutdown(): Promise<void> {
  if (stopping) return;
  stopping = true;
  console.error("daemon: stopping");
  await watchdog.stop({ releaseLeases: true }).catch(() => {});
  try { if (readFileSync(pidPath, "utf8").trim() === String(process.pid)) writeFileSync(pidPath, ""); } catch { /* */ }
  process.exit(0);
}
process.on("SIGINT", () => void shutdown());
process.on("SIGTERM", () => void shutdown());
process.on("SIGUSR1", () => {
  console.error("daemon: SIGUSR1 — forcing watchdog reconnect");
  void watchdog.forceReconnect("sigusr1");
});

await watchdog.start();
await syncConfig();
try { watch(configPath, () => { void syncConfig(); }); } catch { /* may not exist yet */ }
try { watch(stateDir, (_ev, fn) => { if (fn === "config.json") void syncConfig(); }); } catch { /* */ }

console.log(JSON.stringify({
  ok: true,
  event: "ready",
  pid: process.pid,
  following: [...following],
  allowWrites: false,
  config: configPath,
  queue: durable.eventsPath,
  watchdogLog: logFile,
  stateDir,
}));
