#!/usr/bin/env node
/**
 * Agent-facing CLI.
 *   queue drain|peek|stats   — durable notification queue (primary)
 *   wait ...                 — optional one-shot blocker (legacy)
 */
import { join } from "node:path";
import { homedir } from "node:os";
import { compactWaitJson, waitForActionable } from "../src/client/wait.ts";
import { DEFAULT_STATE_DIR, DurableQueue } from "../src/client/durable-queue.ts";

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
  queue stats
      Counts, drain cursor, and file path.
  wait --agent <id>[,<id>] --timeout <seconds> [--consumer <name>]
      Optional one-shot blocker (legacy). Prefer queue drain.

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
