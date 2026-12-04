import { existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { FatalApiError, connectSdkApi, type PaseoApi } from "./api.ts";
import type { AddressingContext } from "./addressing.ts";
import { redact, type Config } from "./config.ts";
import { discover } from "./discovery.ts";
import { pollOnce } from "./poller.ts";
import { Registry } from "./registry.ts";
import { JsonlInbox, LogWakeSink, Router, WebhookWakeSink, type WakeSink } from "./router.ts";
import type { SchedulerEvent } from "./types.ts";
import { LeaseBook } from "./leases.ts";

export const paths = (stateDir: string) => ({
  registry: join(stateDir, "registry.json"),
  leases: join(stateDir, "leases.json"),
  inbox: join(stateDir, "inbox.jsonl"),
  inboxAck: join(stateDir, "inbox.ack"),
  wakeLog: join(stateDir, "wake-fallback.jsonl"),
  status: join(stateDir, "status.json"),
  pid: join(stateDir, "scheduler.pid"),
});

export interface Status {
  state: "starting" | "running" | "backoff" | "fatal" | "stopped";
  pid: number;
  startedAt: string;
  heartbeatAt: string;
  lastTickAt: string | null;
  lastTickMs: number | null;
  chats: number;
  tick: number;
  counters: { urgent: number; deferred: number; wakeFailures: number; added: number; removed: number };
  consecutiveFailures: number;
  lastError: string | null; // always redacted
  wake: "webhook" | "log-fallback";
}

export function buildWakeSink(cfg: Config, p: ReturnType<typeof paths>): WakeSink {
  return cfg.wakeWebhookUrl
    ? new WebhookWakeSink({ url: cfg.wakeWebhookUrl, secret: cfg.wakeWebhookSecret, auth: cfg.wakeWebhookAuth })
    : new LogWakeSink(p.wakeLog);
}

export class Scheduler {
  readonly p: ReturnType<typeof paths>;
  readonly registry: Registry;
  readonly router: Router;
  readonly leases: LeaseBook;
  status: Status;
  private stopped = false;

  readonly cfg: Config;
  readonly api: PaseoApi;

  constructor(cfg: Config, api: PaseoApi, opts: { wake?: WakeSink } = {}) {
    this.cfg = cfg;
    this.api = api;
    this.p = paths(cfg.stateDir);
    mkdirSync(cfg.stateDir, { recursive: true });
    this.registry = Registry.load(this.p.registry, { removeAfterMisses: cfg.removeAfterMisses });
    this.leases = new LeaseBook(this.p.leases);
    const wake = opts.wake ?? buildWakeSink(cfg, this.p);
    this.router = new Router(new JsonlInbox(this.p.inbox), wake);
    const now = new Date().toISOString();
    this.status = {
      state: "starting", pid: process.pid, startedAt: now, heartbeatAt: now, lastTickAt: null, lastTickMs: null,
      chats: this.registry.chats.size, tick: 0, consecutiveFailures: 0, lastError: null,
      counters: { urgent: 0, deferred: 0, wakeFailures: 0, added: 0, removed: 0 },
      wake: cfg.wakeWebhookUrl ? "webhook" : "log-fallback",
    };
  }

  private ctx(): AddressingContext {
    return { borrowed: this.leases.borrowedIds(), leases: this.leases.read(), mentionPatterns: this.cfg.mentionPatterns };
  }

  /** One full cycle: discovery (if due) -> poll -> route. Throws on API failure (caller backs off). */
  async tick(): Promise<{ events: SchedulerEvent[]; urgent: number; deferred: number }> {
    const t0 = Date.now();
    this.registry.applyLeases(this.leases.read());
    const ctx = this.ctx();
    // Discovery doubles as the directory snapshot used by tier-0 diffing, so we list every tick
    // (one cheap call per 100 chats). Each full listing counts as one "miss round" for absent chats.
    const { snapshots, diff } = await discover(this.api, this.registry, { pageSize: this.cfg.pageSize, includeBackground: this.cfg.includeBackground });
    const events: SchedulerEvent[] = [];
    for (const r of diff.removed) {
      if (ctx.borrowed.has(r.id)) {
        this.leases.release(r.id, { cause: "chat-removed" });
        events.push({ id: `${r.id}:chat_removed:${r.removedAt}`, chatId: r.id, chatTitle: r.title, kind: "chat_removed", ts: r.removedAt, text: `borrowed chat ${r.reason}; lease released`, reason: "borrowed" });
      }
    }
    const polled = await pollOnce(this.api, this.registry, snapshots, ctx, { timelinePageLimit: this.cfg.timelinePageLimit });
    for (const e of polled.events) if (e.activateAtSeq !== undefined) this.leases.activate(e.chatId, { reason: e.reason, cursor: { epoch: "", seq: e.activateAtSeq } });
    events.push(...polled.events);
    const routed = await this.router.route(events);

    const c = this.status.counters;
    c.added += diff.added.length;
    c.removed += diff.removed.length;
    c.urgent += routed.urgent.length;
    c.deferred += routed.deferred.length;
    if (routed.wakeError) c.wakeFailures++;
    this.status.chats = this.registry.chats.size;
    this.status.tick++;
    this.status.lastTickAt = new Date().toISOString();
    this.status.lastTickMs = Date.now() - t0;
    this.status.consecutiveFailures = 0;
    const errs = [...polled.errors.map((e) => `${e.chatId}: ${e.message}`), ...(routed.wakeError ? [routed.wakeError] : [])];
    this.status.lastError = errs.length ? redact(errs.join("; ").slice(0, 500), this.cfg) : null;
    return { events, urgent: routed.urgent.length, deferred: routed.deferred.length };
  }

  writeStatus(): void {
    this.status.heartbeatAt = new Date().toISOString();
    const tmp = `${this.p.status}.tmp-${process.pid}`;
    writeFileSync(tmp, JSON.stringify(this.status, null, 2), { mode: 0o600 });
    renameSync(tmp, this.p.status);
  }

  stop(): void {
    this.stopped = true;
  }

  /** Long-running loop. Exit codes: 0 clean stop, 2 fatal (auth/config; supervisor must NOT restart). */
  async run(): Promise<number> {
    this.writeStatus();
    let backoff = 0;
    while (!this.stopped) {
      try {
        this.status.state = "running";
        await this.tick();
        backoff = 0;
      } catch (err: any) {
        this.status.consecutiveFailures++;
        this.status.lastError = redact(String(err?.message ?? err).slice(0, 500), this.cfg);
        if (err instanceof FatalApiError) {
          this.status.state = "fatal";
          this.writeStatus();
          return 2;
        }
        this.status.state = "backoff";
        backoff = Math.min(300_000, Math.max(this.cfg.pollIntervalMs, backoff * 2 || this.cfg.pollIntervalMs));
      }
      this.writeStatus();
      await sleepInterruptible(backoff || this.cfg.pollIntervalMs, () => this.stopped);
    }
    this.status.state = "stopped";
    this.writeStatus();
    return 0;
  }
}

async function sleepInterruptible(ms: number, shouldStop: () => boolean): Promise<void> {
  const end = Date.now() + ms;
  while (Date.now() < end && !shouldStop()) await new Promise((r) => setTimeout(r, Math.min(500, end - Date.now())));
}

export async function connectAndBuild(cfg: Config): Promise<Scheduler> {
  const api = await connectSdkApi({ url: cfg.apiUrl, password: cfg.password });
  return new Scheduler(cfg, api);
}

export function readStatus(stateDir: string): Status | null {
  const f = paths(stateDir).status;
  if (!existsSync(f)) return null;
  try { return JSON.parse(readFileSync(f, "utf8")); } catch { return null; }
}
