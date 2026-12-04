#!/usr/bin/env node
/**
 * Read-only chat monitor: borrow (context only) + activate from now, follow each chat
 * over a WebSocket with a watchdog for zero-downtime reconnect. A bounded EventQueue
 * sits between the socket reader (push is non-blocking) and a single consumer that
 * writes the inbox + summary files.
 *
 * NEVER opened with allowWrites; this file must not call sendMessage, createAgent,
 * or any other write method.
 */
import { appendFileSync, existsSync, mkdirSync, readFileSync, watch, writeFileSync } from "node:fs";
import { join } from "node:path";
import { homedir } from "node:os";
import { configFromEnv } from "../src/client/config.ts";
import { PaseoSession } from "../src/client/session.ts";
import { LeaseBook } from "../src/core/leases.ts";
import { EventQueue } from "../src/client/queue.ts";
import { formatSummaryLine, summarizeEvent } from "../src/client/summary.ts";
import { SessionWatchdog, appendJsonLine } from "../src/client/watchdog.ts";
import type { ChatEvent } from "../src/client/events.ts";

function die(msg: string, code = 64): never {
  console.error(msg);
  process.exit(code);
}

const stateDir = (process.env.PASEO_MONITOR_STATE_DIR ?? join(homedir(), ".local/state/paseo-ai")).trim();
const inboxPath = join(stateDir, "inbox.jsonl");
const summaryPath = join(stateDir, "inbox.summary.jsonl");
const contextPath = join(stateDir, "context.jsonl");
const pidPath = join(stateDir, "monitor.pid");
const watchListPath = join(stateDir, "watch.ids");
const logFile = process.env.PASEO_WATCHDOG_LOG ?? join(stateDir, "watchdog.log");
const reason = process.env.PASEO_MONITOR_REASON ?? "read-only watchdog monitor";
const contextWindow = Math.max(0, Number.parseInt(process.env.PASEO_MONITOR_CONTEXT_WINDOW ?? "20", 10) || 20);

function parseIds(raw: string): string[] {
  return raw.split(/[\s,]+/).map((s) => s.trim()).filter(Boolean);
}
function idsFromEnv(): string[] { return parseIds(process.env.PASEO_MONITOR_CHAT_ID ?? ""); }
function idsFromFile(): string[] {
  try { return existsSync(watchListPath) ? parseIds(readFileSync(watchListPath, "utf8")) : []; } catch { return []; }
}

mkdirSync(stateDir, { recursive: true });
writeFileSync(pidPath, String(process.pid));

const cfg = configFromEnv();
const leases = new LeaseBook(join(stateDir, "leases.json"));
const queue = new EventQueue<ChatEvent>(1024, (n, ev) => {
  appendJsonLine(join(stateDir, "queue-drops.jsonl"), { at: new Date().toISOString(), dropped: n, chatId: ev.chatId, kind: ev.kind });
});

function writeInbox(row: unknown): void {
  appendJsonLine(inboxPath, row);
}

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
      log: (e) => { writeInbox({ type: "session-log", ...e }); },
    }),
  staleMs: Number.parseInt(process.env.PASEO_WATCHDOG_STALE_MS ?? "30000", 10) || 30_000,
  attemptTimeoutMs: 15_000,
  pingIntervalMs: Number.parseInt(process.env.PASEO_WATCHDOG_PING_MS ?? "10000", 10) || 10_000,
  logFile,
  secrets: () => [cfg.password()],
});

// Consumer: one event at a time, never on the socket reader.
async function consume(): Promise<void> {
  for (;;) {
    const ev = await queue.pull();
    const at = new Date().toISOString();
    writeInbox({ at, type: "event", ...ev });
    if (ev.actionable) appendFileSync(summaryPath, formatSummaryLine(ev, at) + "\n");
  }
}
void consume();

async function followChat(chatId: string): Promise<void> {
  if (following.has(chatId)) return;
  const session = watchdog.current;
  if (!session) throw new Error("monitor: no session");
  if (session.allowWrites) die("refusing to run: session is not read-only", 1);
  const { context } = await session.borrow(chatId, reason, { contextWindow });
  const at = new Date().toISOString();
  appendFileSync(
    contextPath,
    context.map((e) => JSON.stringify({ at, type: "context", chatId, ...summarizeEvent(e, at) }) + "\n").join(""),
  );
  for (const e of context) writeInbox({ at, type: "context", ...e });
  const activated = await session.activate(chatId, { reason: "monitor new items from now on" });
  writeInbox({
    at: new Date().toISOString(),
    type: "activated",
    chatId,
    contextItems: context.length,
    activatedAt: activated.activatedAt,
    activationCursor: activated.activationCursor,
    allowWrites: false,
  });
  following.add(chatId);
  const sub = watchdog.follow(chatId, (ev) => queue.push(ev), { cursor: activated.activationCursor });
  if (sub) await sub.ready;
  console.log(JSON.stringify({
    ok: true,
    event: "following",
    pid: process.pid,
    chatId,
    allowWrites: false,
    contextItems: context.length,
    contextPreview: context.map((e) => summarizeEvent(e)),
    activatedAt: activated.activatedAt,
    activationCursor: activated.activationCursor,
    inbox: inboxPath,
    summary: summaryPath,
    contextFile: contextPath,
    watchdogLog: logFile,
  }));
}

async function syncWatchList(): Promise<void> {
  const ids = [...new Set([...idsFromEnv(), ...idsFromFile()])];
  for (const id of ids) {
    try { await followChat(id); }
    catch (e) { console.error(`monitor: failed to follow ${id.slice(0, 8)}: ${String((e as any)?.message ?? e)}`); }
  }
}

let stopping = false;
async function shutdown(): Promise<void> {
  if (stopping) return;
  stopping = true;
  console.error("monitor: stopping");
  await watchdog.stop({ releaseLeases: true }).catch(() => {});
  process.exit(0);
}
process.on("SIGINT", () => void shutdown());
process.on("SIGTERM", () => void shutdown());
process.on("SIGUSR1", () => {
  console.error("monitor: SIGUSR1 — forcing watchdog reconnect");
  void watchdog.forceReconnect("sigusr1");
});

await watchdog.start();
await syncWatchList();
if (!following.size && !idsFromEnv().length) {
  console.error("monitor: no chat ids yet (set PASEO_MONITOR_CHAT_ID or write " + watchListPath + "); watching for additions");
}
try { watch(watchListPath, () => { void syncWatchList(); }); } catch { /* may not exist yet */ }
try { watch(stateDir, (ev, fn) => { if (fn === "watch.ids") void syncWatchList(); }); } catch { /* */ }

console.log(JSON.stringify({
  ok: true,
  event: "ready",
  pid: process.pid,
  following: [...following],
  allowWrites: false,
  inbox: inboxPath,
  summary: summaryPath,
  watchList: watchListPath,
  watchdogLog: logFile,
}));
