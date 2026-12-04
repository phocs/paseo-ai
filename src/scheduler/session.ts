import { mkdirSync, writeFileSync, renameSync, existsSync, readFileSync, unlinkSync } from "node:fs";
import { join } from "node:path";
import { isBorrowed, type AddressingContext } from "./addressing.ts";
import { connectSdkApi, FatalApiError, type PaseoApi } from "./api.ts";
import type { Config } from "./config.ts";
import { redact } from "./config.ts";
import { discover } from "./discovery.ts";
import { pollOnce } from "./poller.ts";
import { Registry } from "./registry.ts";
import { JsonlInbox, LogWakeSink, Router, WebhookWakeSink, type WakeSink, type RouteResult } from "./router.ts";
import { TimelineSubscriber } from "./subscriber.ts";
import { nextBackoff, sleep, TimeoutError } from "./timeouts.ts";
import type { ChatSnapshot, SchedulerEvent } from "./types.ts";
import { BORROWER, LeaseBook, LeaseError, OWNER, type Lease } from "./leases.ts";
import { buildWakeSink, paths, type Status } from "./scheduler.ts";

export interface ChatRow {
  id: string;
  shortId: string;
  title: string | null;
  /** Always "user": every chat is . */
  owner: typeof OWNER;
  /** true while paseo-agent holds a lease ("in use by paseo-agent"). */
  inUseByMe: boolean;
  borrowedAt: string | null;
  releasedAt: string | null;
  leaseReason: string | null;
  status: string;
  provider: string | null;
  parentId: string | null;
  updatedAt: string;
  requiresAttention: boolean;
  /** One-line note. Borrowed chats: from snapshot + new rows. Others: list metadata only. */
  note: string | null;
  pendingPermissions: number;
}

export interface SessionOpenResult {
  rows: ChatRow[];
  total: number;
  inUse: number;
  events: SchedulerEvent[];
  urgent: number;
  deferred: number;
  subscribed: string[];
}

function shortId(id: string): string {
  return id.slice(0, 8);
}

function noteFor(snap: ChatSnapshot, borrowed: boolean, lastText?: string): string | null {
  if (!borrowed) {
    if (snap.requiresAttention) return `metadata: ${snap.attentionReason ?? "attention"}`;
    return null;
  }
  if (snap.pendingPermissions.length) {
    const p = snap.pendingPermissions[0];
    return `pending ${p.kind ?? "permission"}: ${p.title ?? p.name ?? p.id}`;
  }
  if (snap.attentionReason === "error") return snap.lastError ? `error: ${snap.lastError}` : "error";
  if (snap.attentionReason === "permission") return "needs permission";
  if (snap.attentionReason === "finished") return lastText ? `finished — ${lastText}` : "finished";
  if (snap.requiresAttention) return "needs attention";
  if (lastText) return lastText;
  return null;
}

/** Every listed chat is the user's; borrowed ones carry the "in use by paseo-agent" flag. */
export function classifyRows(
  snapshots: ChatSnapshot[],
  ctx: AddressingContext,
  gists: Map<string, string> = new Map(),
  leases: Map<string, Lease> = new Map(),
): ChatRow[] {
  return snapshots
    .filter((s) => !s.archivedAt)
    .map((s) => {
      const borrowed = isBorrowed(s, ctx);
      const l = leases.get(s.id);
      return {
        id: s.id,
        shortId: shortId(s.id),
        title: s.title,
        owner: OWNER,
        inUseByMe: borrowed,
        borrowedAt: l?.borrowedAt ?? null,
        releasedAt: l?.releasedAt ?? null,
        leaseReason: l?.reason ?? null,
        status: String(s.status),
        provider: s.provider ?? null,
        parentId: s.parentId,
        updatedAt: s.updatedAt,
        requiresAttention: s.requiresAttention,
        note: noteFor(s, borrowed, gists.get(s.id)),
        pendingPermissions: s.pendingPermissions.length,
      };
    });
}

export function formatTable(rows: ChatRow[]): string {
  const lines = ["shortId   owner  in-use                  status       attn  title / note"];
  for (const r of rows) {
    const attn = r.requiresAttention ? "yes" : "no";
    const title = (r.title ?? "(untitled)").slice(0, 50);
    const inUse = r.inUseByMe ? "in use by paseo-agent" : "-";
    const why = r.inUseByMe && r.note ? ` — ${r.note}` : "";
    lines.push(`${r.shortId.padEnd(8)}  ${r.owner.padEnd(5)}  ${inUse.padEnd(22)}  ${r.status.padEnd(12)} ${attn.padEnd(4)}  ${title}${why}`);
  }
  return lines.join("\n");
}

export interface SessionHooks {
  now?: () => number;
  connect?: (cfg: Config) => Promise<PaseoApi>;
  wake?: WakeSink;
}

/**
 * On-demand Paseo session: one fresh multiplexed /ws client, a one-shot discovery,
 * live subscriptions ONLY on chats borrowed by paseo-agent, auto-detach at TTL (or session close).
 * Every chat belongs to the user. Detaching (close or TTL) releases every lease.
 */
export class Session {
  readonly p: ReturnType<typeof paths>;
  readonly registry: Registry;
  readonly leases: LeaseBook;
  readonly router: Router;
  status: Status & {
    expiresAt: string | null;
    inUse: number;
    subscribed: number;
    stage: string;
  };
  private api: PaseoApi | null = null;
  private subscriber: TimelineSubscriber | null = null;
  private stopped = false;
  private snapshots: ChatSnapshot[] = [];
  private expiresAtMs: number | null = null;

  readonly cfg: Config;
  private readonly hooks: SessionHooks;

  constructor(cfg: Config, hooks: SessionHooks = {}) {
    this.cfg = cfg;
    this.hooks = hooks;
    this.p = paths(cfg.stateDir);
    mkdirSync(cfg.stateDir, { recursive: true });
    this.registry = Registry.load(this.p.registry, { removeAfterMisses: cfg.removeAfterMisses });
    this.leases = new LeaseBook(this.p.leases);
    const wake = hooks.wake ?? buildWakeSink(cfg, this.p);
    this.router = new Router(new JsonlInbox(this.p.inbox), wake);
    const now = new Date().toISOString();
    this.status = {
      state: "stopped",
      pid: process.pid,
      startedAt: now,
      heartbeatAt: now,
      lastTickAt: null,
      lastTickMs: null,
      chats: this.registry.chats.size,
      tick: 0,
      consecutiveFailures: 0,
      lastError: null,
      counters: { urgent: 0, deferred: 0, wakeFailures: 0, added: 0, removed: 0 },
      wake: cfg.wakeWebhookUrl ? "webhook" : "log-fallback",
      expiresAt: null,
      inUse: 0,
      subscribed: 0,
      stage: "idle",
    };
  }

  ctx(): AddressingContext {
    return { borrowed: this.leases.borrowedIds(), leases: this.leases.read(), mentionPatterns: this.cfg.mentionPatterns };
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

  /** Connect, discover once, catch up MY chats, optionally attach live subscriptions. */
  async open(opts: { subscribe?: boolean } = {}): Promise<SessionOpenResult> {
    const subscribe = opts.subscribe !== false && this.cfg.sessionTtlMs !== 0;
    this.stopped = false;
    this.status.state = "starting";
    this.status.stage = "connect";
    this.writeStatus();
    const connect = this.hooks.connect ?? ((c: Config) => connectSdkApi({
      url: c.apiUrl,
      password: c.password,
      connectTimeoutMs: c.connectTimeoutMs,
      rpcTimeoutMs: c.rpcTimeoutMs,
    }));
    try {
      this.api = await connect(this.cfg);
      return await this.bootstrap(subscribe);
    } catch (err) {
      await this.detach();
      throw err;
    }
  }

  private async bootstrap(subscribe: boolean): Promise<SessionOpenResult> {
    this.registry.applyLeases(this.leases.read()); // fresh borrows re-baseline (no history processed)
    const ctx = this.ctx();
    this.status.stage = "discover";
    this.writeStatus();
    const { snapshots, diff } = await discover(this.api!, this.registry, {
      pageSize: this.cfg.pageSize,
      includeBackground: this.cfg.includeBackground,
    });
    this.snapshots = snapshots;

    this.status.stage = "catch-up";
    const events: SchedulerEvent[] = [];
    for (const r of diff.removed) {
      if (ctx.borrowed.has(r.id)) {
        this.leases.release(r.id, { cause: "chat-removed" });
        events.push({
          id: `${r.id}:chat_removed:${r.removedAt}`,
          chatId: r.id,
          chatTitle: r.title,
          kind: "chat_removed",
          ts: r.removedAt,
          text: `borrowed chat ${r.reason}; lease released`,
          reason: "borrowed",
        });
      }
    }
    const polled = await pollOnce(this.api!, this.registry, snapshots, ctx, {
      timelinePageLimit: this.cfg.timelinePageLimit,
    });
    events.push(...polled.events);

    const gists = new Map<string, string>();
    for (const e of events) {
      if (e.chatId && e.text) gists.set(e.chatId, e.text);
    }
    const leaseMap = this.leases.read();
    this.registry.applyLeases(leaseMap);
    this.registry.save();
    const rows = classifyRows(snapshots, this.ctx(), gists, leaseMap);

    let subscribed: string[] = [];
    if (subscribe) {
      this.status.stage = "subscribe";
      this.subscriber?.close();
      this.subscriber = new TimelineSubscriber(this.api!, this.registry, ctx, {
        onEvents: (evts) => { void this.route(evts); },
      });
      subscribed = await this.subscriber.sync(snapshots);
    }

    const routed = await this.route(events);
    const inUse = rows.filter((r) => r.inUseByMe).length;
    this.status.state = subscribe ? "running" : "stopped";
    this.status.stage = subscribe ? "attached" : "detached";
    this.status.chats = this.registry.chats.size;
    this.status.inUse = inUse;
    this.status.subscribed = subscribed.length;
    this.status.tick++;
    this.status.lastTickAt = new Date().toISOString();
    this.status.counters.added += diff.added.length;
    this.status.counters.removed += diff.removed.length;
    const ttl = this.cfg.sessionTtlMs;
    if (subscribe && ttl > 0) {
      this.expiresAtMs = Date.now() + ttl;
      this.status.expiresAt = new Date(this.expiresAtMs).toISOString();
    } else {
      this.expiresAtMs = null;
      this.status.expiresAt = null;
    }
    this.writeStatus();
    return { rows, total: rows.length, inUse, events, urgent: routed.urgent.length, deferred: routed.deferred.length, subscribed };
  }

  /**
   * Borrow a user's chat for a task. Only after this may the session read its timeline, subscribe
   * to it, or write to it. Accepts a full id or an unambiguous short id of a known chat.
   */
  async borrow(chatId: string, reason: string, task?: string | null): Promise<Lease> {
    const id = this.registry.resolveId(chatId) ?? (this.registry.chats.size === 0 ? chatId : null);
    if (!id) throw new LeaseError(`borrow: unknown or ambiguous chat id ${chatId} (run discovery first)`);
    const lease = this.leases.borrow(id, { reason, task });
    await this.syncLeases();
    return lease;
  }

  /** Return a chat to the user's pool and drop its live subscription. */
  async release(chatId: string): Promise<Lease | null> {
    const id = this.registry.resolveId(chatId) ?? chatId;
    const lease = this.leases.release(id, { cause: "released" });
    await this.syncLeases();
    return lease;
  }

  /** Re-read the lease book (it may be changed by another process) and align subscriptions. */
  async syncLeases(): Promise<void> {
    const leaseMap = this.leases.read();
    this.registry.applyLeases(leaseMap);
    this.registry.save();
    const ctx = this.ctx();
    this.status.inUse = ctx.borrowed.size;
    if (this.subscriber) {
      await this.subscriber.sync(this.snapshots, ctx);
      this.status.subscribed = this.subscriber.subscribed.length;
    }
  }

  /** Agent-chosen start of active notifications for a borrowed chat (see LeaseBook.activate). */
  async activate(chatId: string, reason: string, from?: { epoch: string; seq: number }): Promise<Lease> {
    const id = this.registry.resolveId(chatId) ?? chatId;
    const lease = this.leases.activate(id, { reason, cursor: from ?? (this.registry.get(id)?.cursor ?? null) });
    await this.syncLeases();
    return lease;
  }

  private async route(events: SchedulerEvent[]): Promise<RouteResult> {
    for (const e of events) {
      if (e.activateAtSeq !== undefined && !this.leases.get(e.chatId)?.activatedAt) {
        this.leases.activate(e.chatId, { reason: e.reason, cursor: { epoch: "", seq: e.activateAtSeq } });
      }
    }
    if (this.subscriber) this.subscriber.ctx = this.ctx();
    const routed = await this.router.route(events);
    this.status.counters.urgent += routed.urgent.length;
    this.status.counters.deferred += routed.deferred.length;
    if (routed.wakeError) {
      this.status.counters.wakeFailures++;
      this.status.lastError = redact(routed.wakeError, this.cfg);
    }
    return routed;
  }

  /**
   * Stay attached until TTL, stop(), or a fatal error. On drop: close the stuck client,
   * wait with exponential backoff, connect a FRESH client, catch up from cursors, resubscribe.
   */
  async runAttached(): Promise<number> {
    let backoff = 0;
    while (!this.stopped && (this.expiresAtMs == null || Date.now() < this.expiresAtMs)) {
      this.writeStatus();
      if (!this.api) {
        const connect = this.hooks.connect ?? ((c: Config) => connectSdkApi({
          url: c.apiUrl,
          password: c.password,
          connectTimeoutMs: c.connectTimeoutMs,
          rpcTimeoutMs: c.rpcTimeoutMs,
        }));
        this.status.stage = "reconnect";
        this.status.state = "backoff";
        this.writeStatus();
        try {
          this.api = await connect(this.cfg);
          await this.bootstrap(true);
          backoff = 0;
        } catch (err: any) {
          this.status.consecutiveFailures++;
          this.status.lastError = redact(String(err?.message ?? err).slice(0, 500), this.cfg);
          if (err instanceof FatalApiError) {
            this.status.state = "fatal";
            this.status.stage = "fatal";
            this.writeStatus();
            await this.detach("fatal");
            return 2;
          }
          backoff = nextBackoff(backoff, this.cfg.reconnectBaseMs, this.cfg.reconnectMaxMs);
          await sleep(backoff, () => this.stopped || (this.expiresAtMs != null && Date.now() >= this.expiresAtMs));
          continue;
        }
      }
      await this.syncLeases().catch(() => { /* next tick retries */ });
      await sleep(500, () => this.stopped || (this.expiresAtMs != null && Date.now() >= this.expiresAtMs));
    }
    const ttlHit = this.expiresAtMs != null && Date.now() >= this.expiresAtMs;
    await this.detach(ttlHit ? "ttl" : "session-closed");
    return 0;
  }

  /** Detach: drop subscriptions, close the socket, and release EVERY lease back to the user. */
  async detach(cause: "session-closed" | "ttl" | "fatal" = "session-closed"): Promise<void> {
    this.stopped = true;
    try {
      this.leases.releaseAll({ cause });
      this.registry.applyLeases(this.leases.read());
      this.registry.save();
    } catch { /* never block detach */ }
    this.status.inUse = 0;
    this.subscriber?.close();
    this.subscriber = null;
    const api = this.api;
    this.api = null;
    if (api) await api.close().catch(() => {});
    if (this.status.state !== "fatal") {
      this.status.state = "stopped";
      this.status.stage = "detached";
    }
    this.status.subscribed = 0;
    this.status.expiresAt = null;
    this.writeStatus();
    try { if (existsSync(this.p.pid)) unlinkSync(this.p.pid); } catch { /* */ }
  }
}

export function writePid(stateDir: string, pid: number): void {
  mkdirSync(stateDir, { recursive: true });
  writeFileSync(paths(stateDir).pid, String(pid), { mode: 0o600 });
}

export function readPid(stateDir: string): number | null {
  try {
    const n = Number.parseInt(readFileSync(paths(stateDir).pid, "utf8"), 10);
    return Number.isFinite(n) ? n : null;
  } catch {
    return null;
  }
}
