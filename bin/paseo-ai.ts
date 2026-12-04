#!/usr/bin/env node
/**
 * Agent-facing CLI. Subcommands:
 *   wait --agent <id>[,<id>] --timeout <s> [--consumer <name>]
 *     Block until the next actionable inbox event (fs.watch; exit 0) or time out (exit 2).
 */
import { join } from "node:path";
import { homedir } from "node:os";
import { compactWaitJson, waitForActionable } from "../src/client/wait.ts";

const [cmd, ...args] = process.argv.slice(2);

function flag(name: string): boolean { return args.includes(name); }
function flagValue(name: string): string | undefined {
  const i = args.indexOf(name);
  return i >= 0 ? args[i + 1] : undefined;
}

function usage(): never {
  console.error(`paseo-ai <command>
  wait --agent <id>[,<id>] --timeout <seconds> [--consumer <name>]
      Block until the next actionable event after this consumer's cursor.
      Prints one compact JSON line (agentId, kind, time, first 300 chars) and exits 0.
      Exits 2 on timeout. Reads the monitor inbox with fs.watch (not a poll).
      State dir: PASEO_MONITOR_STATE_DIR or ~/.local/state/paseo-ai`);
  process.exit(64);
}

if (!cmd || cmd === "-h" || cmd === "--help") usage();

if (cmd === "wait") {
  const raw = flagValue("--agent") ?? flagValue("--agents") ?? "";
  const ids = raw.split(",").map((s) => s.trim()).filter(Boolean);
  const timeoutS = Number(flagValue("--timeout") ?? "0");
  if (!ids.length || !Number.isFinite(timeoutS) || timeoutS < 0) usage();
  const stateDir = (process.env.PASEO_MONITOR_STATE_DIR ?? join(homedir(), ".local/state/paseo-ai")).trim();
  const consumer = (flagValue("--consumer") ?? "default").replace(/[^A-Za-z0-9._-]/g, "_");
  const inboxPath = process.env.PASEO_MONITOR_INBOX ?? join(stateDir, "inbox.jsonl");
  const consumerPath = join(stateDir, "consumers", `${consumer}.json`);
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
