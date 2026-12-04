#!/usr/bin/env node
/**
 * Agent-facing CLI.
 *   queue drain|peek|stats|wait  — durable notification queue (primary)
 *   wait ...                     — optional one-shot blocker on legacy inbox.jsonl
 */
import { join } from "node:path";
import { compactWaitJson, waitForActionable } from "../src/client/wait.ts";
import { DEFAULT_STATE_DIR, DurableQueue } from "../src/client/durable-queue.ts";
import { waitForReady } from "../src/client/queue-wait.ts";

const [cmd, ...rest] = process.argv.slice(2);
const args = rest;

function flag(name: string): boolean { return args.includes(name); }
function flagValue(name: string): string | undefined {
  const i = args.indexOf(name);
  return i >= 0 ? args[i + 1] : undefined;
}
function stateDir(): string {
  return (process.env.PASEO_STATE_DIR ?? process.env.PASEO_MONITOR_STATE_DIR ?? DEFAULT_STATE_DIR).trim();
}

function usage(): never {
  console.error(`paseo-ai <command>
  queue drain [--since <id>] [--chat <id>]
      Print pending ready events as JSON lines and advance the drain cursor.
  queue peek [--since <id>] [--chat <id>]
      Print pending ready events without advancing the cursor.
  queue wait [--timeout <seconds>] [--chat <id>] [--peek]
      Block (fs.watch, not a poll) until the next ready event, print it, and
      advance the drain cursor (unless --peek). Exit 0 on hit, 2 on timeout.
      Default timeout: 30s. Prefer this over polling queue drain.
  queue stats
      Counts, drain cursor, and file path.
  wait --agent <id>[,<id>] --timeout <seconds> [--consumer <name>]
      Optional one-shot blocker on legacy inbox.jsonl. Prefer queue wait.

  State dir: PASEO_STATE_DIR or ${DEFAULT_STATE_DIR}`);
  process.exit(64);
}

if (!cmd || cmd === "-h" || cmd === "--help") usage();

if (cmd === "queue") {
  const sub = args[0];
  const q = new DurableQueue(stateDir());
  const sinceRaw = flagValue("--since");
  const since = sinceRaw !== undefined ? Number(sinceRaw) : undefined;
  if (sinceRaw !== undefined && !Number.isFinite(since)) usage();
  const chatId = flagValue("--chat") ?? flagValue("--agent");
  if (sub === "stats") {
    console.log(JSON.stringify(q.stats(), null, 2));
    process.exit(0);
  }
  if (sub === "peek" || sub === "drain") {
    const rows = sub === "drain" ? q.drain({ since, chatId }) : q.peek({ since, chatId });
    for (const r of rows) console.log(JSON.stringify(r));
    process.exit(0);
  }
  if (sub === "wait") {
    const timeoutRaw = flagValue("--timeout") ?? "30";
    const timeoutS = Number(timeoutRaw);
    if (!Number.isFinite(timeoutS) || timeoutS < 0) usage();
    const peekOnly = flag("--peek");
    const t0 = Date.now();
    const rows = await waitForReady({
      stateDir: stateDir(),
      timeoutMs: Math.round(timeoutS * 1000),
      chatId,
      drain: !peekOnly,
    });
    if (!rows) process.exit(2);
    const waitMs = Date.now() - t0;
    for (const r of rows) {
      console.log(JSON.stringify({ ...r, waitMs }));
    }
    process.exit(0);
  }
  usage();
}

if (cmd === "wait") {
  const raw = flagValue("--agent") ?? flagValue("--agents") ?? "";
  const ids = raw.split(",").map((s) => s.trim()).filter(Boolean);
  const timeoutS = Number(flagValue("--timeout") ?? "0");
  if (!ids.length || !Number.isFinite(timeoutS) || timeoutS < 0) usage();
  const dir = stateDir();
  const consumer = (flagValue("--consumer") ?? "default").replace(/[^A-Za-z0-9._-]/g, "_");
  const inboxPath = process.env.PASEO_MONITOR_INBOX ?? join(dir, "inbox.jsonl");
  const consumerPath = join(dir, "consumers", `${consumer}.json`);
  const hit = await waitForActionable({
    inboxPath,
    agentIds: ids,
    timeoutMs: Math.round(timeoutS * 1000),
    consumerPath,
  });
  if (!hit) process.exit(2);
  console.log(compactWaitJson(hit));
  process.exit(0);
}

usage();
