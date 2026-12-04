#!/usr/bin/env node
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describeConfig, loadConfig, redact } from "../src/scheduler/config.ts";
import { paths, readStatus } from "../src/scheduler/scheduler.ts";
import { Session, formatTable, readPid, writePid } from "../src/scheduler/session.ts";
import { LeaseBook } from "../src/scheduler/leases.ts";
import { Registry } from "../src/scheduler/registry.ts";
import { migrateFromScheduler } from "../src/scheduler/migrate.ts";

const repoRoot = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const [cmd, ...args] = process.argv.slice(2);

function usage(): never {
  console.log(`paseo-scheduler <command>
  session open [--once] [--ttl <ms>]
                        on-demand session: connect, one-shot discovery, subscribe ONLY to borrowed chats.
                        Closing the session (or TTL) releases every lease.
                        --once  discover + catch-up + print table + detach (no linger).
                        default attaches until SCHEDULER_SESSION_TTL_MS (15min) or session close.
  session close         detach a running session (SIGTERM to its pid)
  session status [--json]
  config                effective config, secrets masked
  chats [--json]        all known chats (all are the user's) with the "in use by paseo-agent" flag (offline)
  lease borrow <chatId> --reason "<why>" [--task <tag>]
                        mark a user's chat as in use by paseo-agent (required before reading/subscribing/writing)
  lease borrow ... [--auto-mention]  opt into auto-activation when a message addresses the agent
  lease activate <chatId> --reason "<why>"
                        start routing notifications for a borrowed chat (until then: context only)
  lease release <chatId>  return it to the user's pool
  lease list [--json]   current and past leases
  migrate --from <oldStateDir> --borrowed id1,id2 --borrowed-at <iso> --released-at <iso> --reason "<why>"
  inbox [--ack] [--all] unread events (JSONL)`);
  process.exit(64);
}

function readInboxLines(stateDir: string, all: boolean): { lines: string[]; size: number } {
  const p = paths(stateDir);
  if (!existsSync(p.inbox)) return { lines: [], size: 0 };
  const buf = readFileSync(p.inbox);
  let off = 0;
  if (!all && existsSync(p.inboxAck)) off = Math.min(buf.length, Number.parseInt(readFileSync(p.inboxAck, "utf8"), 10) || 0);
  return { lines: buf.subarray(off).toString("utf8").split("\n").filter(Boolean), size: buf.length };
}

function flag(name: string): boolean {
  return args.includes(name);
}
function flagValue(name: string): string | undefined {
  const i = args.indexOf(name);
  return i >= 0 ? args[i + 1] : undefined;
}

async function main(): Promise<number> {
  if (!cmd || cmd === "help" || cmd === "--help") usage();

  if (cmd === "config") {
    console.log(JSON.stringify(describeConfig(loadConfig({ repoRoot })), null, 2));
    return 0;
  }
  if (cmd === "status" || (cmd === "session" && args[0] === "status")) {
    const cfg = loadConfig({ repoRoot, requireCredentials: false });
    const st = readStatus(cfg.stateDir) as any;
    if (!st) { console.log("no session (no status file)"); return 3; }
    const pid = readPid(cfg.stateDir) ?? st.pid;
    let alive = false;
    if (pid) { try { process.kill(pid, 0); alive = true; } catch { alive = false; } }
    const attached = alive && (st.state === "running" || st.state === "starting" || st.state === "backoff");
    if (args.includes("--json") || flag("--json")) console.log(JSON.stringify({ ...st, alive, attached }));
    else {
      const stage = st.stage ? ` stage=${st.stage}` : "";
      console.log(`${attached ? "ATTACHED" : st.state === "fatal" ? "FATAL" : "DETACHED"} state=${st.state}${stage} pid=${pid} alive=${alive} chats=${st.chats} inUse=${st.inUse ?? 0} subscribed=${st.subscribed ?? 0}${st.lastError ? ` lastError=${st.lastError}` : ""}`);
    }
    return attached ? 0 : st.state === "fatal" ? 2 : 3;
  }
  if (cmd === "chats") {
    const cfg = loadConfig({ repoRoot, requireCredentials: false });
    const reg = Registry.load(paths(cfg.stateDir).registry);
    reg.applyLeases(new LeaseBook(paths(cfg.stateDir).leases).read());
    const rows = reg.list().map((e) => ({ id: e.id, title: e.title, status: e.status, owner: e.owner, borrowedBy: e.borrowedBy, inUseByMe: e.borrowedBy !== null, borrowedAt: e.borrowedAt, releasedAt: e.releasedAt, reason: e.reason }));
    if (flag("--json")) console.log(JSON.stringify(rows, null, 2));
    else for (const r of rows) console.log(`${r.id.slice(0, 8)}  owner=${r.owner}  ${r.inUseByMe ? "IN USE by paseo-agent" : "free".padEnd(23)}  ${r.status.padEnd(8)}  ${r.title ?? ""}`);
    return 0;
  }
  if (cmd === "lease") {
    const cfg = loadConfig({ repoRoot, requireCredentials: false });
    const book = new LeaseBook(paths(cfg.stateDir).leases);
    const reg = Registry.load(paths(cfg.stateDir).registry);
    const [sub, rawId] = args;
    if (sub === "list") {
      const all = [...book.read().values()];
      if (flag("--json")) console.log(JSON.stringify(all, null, 2));
      else for (const l of all) console.log(`${l.chatId.slice(0, 8)}  owner=${l.owner}  borrowedBy=${l.borrowedBy ?? "-"}  borrowedAt=${l.borrowedAt ?? "-"}  activatedAt=${l.activatedAt ?? "-"}  releasedAt=${l.releasedAt ?? "-"}  ${l.reason ?? ""}`);
      return 0;
    }
    if (!rawId || (sub !== "borrow" && sub !== "release" && sub !== "activate")) usage();
    const id = reg.resolveId(rawId) ?? rawId;
    if (sub === "borrow") {
      const reason = flagValue("--reason");
      if (!reason) { console.error("lease borrow needs --reason"); return 64; }
      const l = book.borrow(id, { reason, task: flagValue("--task") ?? null, autoActivate: { onMention: flag("--auto-mention") } });
      console.log(`borrowed ${l.chatId} (owner=user) since ${l.borrowedAt}; NOT activated (context only) — run 'lease activate' to start notifications`);
    } else if (sub === "activate") {
      const reason = flagValue("--reason");
      if (!reason) { console.error("lease activate needs --reason"); return 64; }
      const l = book.activate(id, { reason });
      console.log(`activated ${l.chatId} at ${l.activatedAt}`);
    } else {
      const l = book.release(id);
      console.log(l ? `released ${l.chatId} at ${l.releasedAt}` : `${id} was not borrowed`);
    }
    return 0;
  }
  if (cmd === "migrate") {
    const cfg = loadConfig({ repoRoot, requireCredentials: false });
    const from = flagValue("--from");
    const borrowed = (flagValue("--borrowed") ?? "").split(",").map((x) => x.trim()).filter(Boolean);
    const borrowedAt = flagValue("--borrowed-at");
    const releasedAt = flagValue("--released-at");
    const reason = flagValue("--reason") ?? "migrated from paseo-scheduler session";
    if (!from || !borrowedAt || !releasedAt) usage();
    const r = migrateFromScheduler({ fromStateDir: from, toStateDir: cfg.stateDir, borrowed, borrowedAt, releasedAt, reason });
    console.log(`migrated ${r.registry.chats.size} chats (all owner=user); historical leases: ${borrowed.length - r.unresolved.length}${r.unresolved.length ? `; unresolved: ${r.unresolved.join(",")}` : ""}`);
    return 0;
  }
  if (cmd === "inbox") {
    const cfg = loadConfig({ repoRoot, requireCredentials: false });
    const { lines, size } = readInboxLines(cfg.stateDir, flag("--all"));
    for (const l of lines) console.log(l);
    if (flag("--ack")) writeFileSync(paths(cfg.stateDir).inboxAck, String(size));
    return 0;
  }

  if (cmd === "session" && args[0] === "close") {
    const cfg = loadConfig({ repoRoot, requireCredentials: false });
    const pid = readPid(cfg.stateDir);
    if (pid) {
      try { process.kill(pid, "SIGTERM"); console.log(`signaled session pid ${pid}`); return 0; }
      catch { console.log("session pid not running"); return 3; }
    }
    console.log("no session pid");
    return 3;
  }

  if (cmd === "session" && args[0] === "open") {
    const cfg = loadConfig({ repoRoot });
    const once = flag("--once");
    const ttlArg = flagValue("--ttl");
    if (ttlArg) cfg.sessionTtlMs = Number.parseInt(ttlArg, 10);
    if (once) cfg.sessionTtlMs = 0;
    const session = new Session(cfg);
    writePid(cfg.stateDir, process.pid);
    const onStop = () => session.stop();
    for (const sig of ["SIGTERM", "SIGINT"] as const) process.on(sig, onStop);
    try {
      const result = await session.open({ subscribe: !once });
      console.log(`chats=${result.total} (all owner=user) inUseByMe=${result.inUse} subscribed=${result.subscribed.length} urgent=${result.urgent} deferred=${result.deferred}`);
      console.log(formatTable(result.rows));
      if (once) {
        await session.detach();
        console.log("detached");
        return 0;
      }
      const code = await session.runAttached();
      console.log("detached");
      return code;
    } catch (e: any) {
      await session.detach().catch(() => {});
      throw e;
    }
  }

  usage();
}

main().then(
  (code) => process.exit(code),
  (e) => {
    let msg = String(e?.message ?? e);
    try { msg = redact(msg, loadConfig({ repoRoot, requireCredentials: false })); } catch { /* */ }
    console.error(`error: ${msg}`);
    process.exit(e?.name === "FatalApiError" || String(e?.message ?? "").startsWith("auth:") ? 2 : 1);
  },
);
