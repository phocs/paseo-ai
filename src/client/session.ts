import { randomUUID } from "node:crypto";
import { createPaseoClient, type PaseoClient } from "@getpaseo/client";
import { BORROWER, isActionable, LeaseBook, LeaseError, type Lease } from "../core/leases.ts";
import { configFromEnv, type ConnectionConfig } from "./config.ts";
import { diagnose, type DiagnoseReport } from "./diagnose.ts";
import { PaseoStageError, toStageError, type Stage } from "./errors.ts";
import { cursorFromPage, eventsAfterCursor, eventsFromTimelinePage, normalizeStreamEvent, type ChatEvent, type Cursor } from "./events.ts";
import { DEFAULT_TIMEOUTS, withTimeout, type Timeouts } from "./timeouts.ts";

export type CloseReason = "closed" | "idle" | "max-window" | "connection-lost" | "error";

export interface SessionOptions {
  /** Defaults to configFromEnv() (PASEO_API_URL / PASEO_API_PASSWORD). */
  config?: ConnectionConfig;
  clientId?: string;
  /** Write-capable methods throw unless this is true (and the chat is borrowed). */
  allowWrites?: boolean;
  /** Auto-detach after this long with no calls and no delivered events (default 5 min, 0 = off). */
  idleMs?: number;
  /** Hard cap on the session window (default 30 min, 0 = off). */
  maxMs?: number;
  timeouts?: Partial<Timeouts>;
  reconnect?: { enabled?: boolean; baseDelayMs?: number; maxDelayMs?: number; giveUpAfterMs?: number };
  /** Lease book. Default: in-memory (session-scoped). Pass a file-backed one to share with the scheduler. */
  leases?: LeaseBook;
  /** Run the password-free DNS/TCP/TLS/HTTP probe when connecting fails, and attach it to the error. */
  diagnoseOnFailure?: boolean;
  /** Redacted lifecycle log sink (never receives the password). */
  log?: (event: { at: string; event: string; [k: string]: unknown }) => void;
  /** Patterns that count as "a message addressed to me" for the onMention auto-activation trigger. */
  mentionPatterns?: RegExp[];
  /** Test seam. */
  createClient?: typeof createPaseoClient;
}

export interface BorrowOptions {
  task?: string;
  /** Recent items returned as CONTEXT ONLY (default 20, 0 = none). Never actionable. */
  contextWindow?: number;
  /** Opt-in automatic activation triggers (default: off). */
  autoActivate?: { onMention?: boolean; onOwnPromptFinish?: boolean };
}

export interface BorrowResult {
  lease: Lease;
  /** Bounded recent context (oldest first), each marked { context: true, actionable: false }. */
  context: ChatEvent[];
}

/** Metadata-only summary. Listing a chat never reads its transcript. */
export interface ChatSummary {
  id: string;
  title: string | null;
  owner: "user";
  inUseByAgent: boolean;
  status: string;
  provider: string | null;
  model: string | null;
  cwd: string | null;
  workspaceId: string | null;
  parentId: string | null;
  createdAt: string | null;
  updatedAt: string | null;
  archivedAt: string | null;
  requiresAttention: boolean;
  attentionReason: string | null;
  pendingPermissions: { id: string; kind?: string; title?: string; name?: string }[];
  labels: Record<string, string>;
}

export interface WorkspaceSummary {
  id: string;
  name: string | null;
  title: string | null;
  directory: string | null;
  projectId: string | null;
  projectName: string | null;
  kind: string | null;
  status: string | null;
  createdAt: string | null;
}

export interface EventSubscription {
  readonly chatId: string;
  /** Resolves once live delivery is established (and any catch-up from `cursor` was delivered). */
  readonly ready: Promise<void>;
  /** Last timeline position delivered; persist it to resume in a later session. */
  cursor(): Cursor | null;
  close(): Promise<void>;
}

export class SessionClosedError extends PaseoStageError {
  constructor(reason: string) {
    super("session", `session is closed (${reason})`, { retryable: false, code: "SESSION_CLOSED" });
    this.name = "SessionClosedError";
  }
}

const PARENT_LABEL = "paseo.parent-agent-id";

function toChat(raw: any, borrowed: Set<string>): ChatSummary {
  const labels: Record<string, string> = raw?.labels && typeof raw.labels === "object" ? { ...raw.labels } : {};
  const s = (v: unknown) => (typeof v === "string" ? v : null);
  return {
    id: String(raw.id),
    title: s(raw.title),
    owner: "user",
    inUseByAgent: borrowed.has(String(raw.id)),
    status: String(raw.status ?? "unknown"),
    provider: s(raw.provider),
    model: s(raw.model),
    cwd: s(raw.cwd),
    workspaceId: s(raw.workspaceId),
    parentId: labels[PARENT_LABEL] ?? null,
    createdAt: s(raw.createdAt),
    updatedAt: s(raw.updatedAt),
    archivedAt: s(raw.archivedAt),
    requiresAttention: raw.requiresAttention === true,
    attentionReason: s(raw.attentionReason),
    pendingPermissions: Array.isArray(raw.pendingPermissions)
      ? raw.pendingPermissions.map((p: any) => ({ id: String(p.id), kind: p.kind, title: p.title, name: p.name }))
      : [],
    labels,
  };
}

function toWorkspace(w: any): WorkspaceSummary {
  const s = (v: unknown) => (typeof v === "string" ? v : null);
  return {
    id: String(w.id),
    name: s(w.name),
    title: s(w.title),
    directory: s(w.workspaceDirectory),
    projectId: s(w.projectId),
    projectName: s(w.projectDisplayName),
    kind: s(w.workspaceKind),
    status: s(w.status),
    createdAt: s(w.createdAt),
  };
}

/**
 * One explicit working session against a Paseo daemon: open -> work -> close.
 * - One WebSocket (the SDK multiplexes all chats on /ws); nothing stays connected after close().
 * - Every stage is time-bounded; errors carry `.stage`.
 * - All chats belong to the user. Transcripts, subscriptions and writes require borrow().
 * - Writes additionally require `allowWrites: true`.
 */
export class PaseoSession {
  readonly id = randomUUID();
  readonly config: ConnectionConfig;
  readonly allowWrites: boolean;
  readonly leases: LeaseBook;
  readonly openedAt: number;
  private readonly client: PaseoClient;
  private readonly t: Timeouts;
  private readonly opts: SessionOptions;
  private state: "open" | "closing" | "closed" = "open";
  private reason: CloseReason | null = null;
  private lastActivity = Date.now();
  private timers: NodeJS.Timeout[] = [];
  private disconnectedSince: number | null = null;
  private readonly subs = new Set<EventSubscription>();
  private readonly closeListeners = new Set<(r: CloseReason) => void>();
  private readonly borrowedHere = new Set<string>();
  private readonly ownPrompts = new Set<string>();

  private constructor(client: PaseoClient, cfg: ConnectionConfig, opts: SessionOptions, t: Timeouts) {
    this.client = client;
    this.config = cfg;
    this.opts = opts;
    this.t = t;
    this.allowWrites = opts.allowWrites === true;
    this.leases = opts.leases ?? new LeaseBook(null);
    this.openedAt = Date.now();
  }

  /** Connect + authenticate with a hard deadline. Fails fast on refusal/auth; never hangs. */
  static async open(opts: SessionOptions = {}): Promise<PaseoSession> {
    const cfg = opts.config ?? configFromEnv();
    const t: Timeouts = { ...DEFAULT_TIMEOUTS, ...opts.timeouts };
    const secrets = [cfg.password()];
    const log = (event: string, extra: Record<string, unknown> = {}) => opts.log?.({ at: new Date().toISOString(), event, ...extra });
    const make = opts.createClient ?? createPaseoClient;
    const client = make({
      url: cfg.wsUrl,
      ...(cfg.hasPassword ? { password: cfg.password() } : {}),
      clientId: opts.clientId ?? `paseo-ai-${randomUUID().slice(0, 8)}`,
      connectTimeoutMs: t.connect,
      // Post-connect drops are retried by the SDK (it restores subscriptions). The initial connect is
      // bounded by our own deadline + fail-fast watcher below, because with reconnect enabled the SDK's
      // connect() never settles on a handshake timeout.
      reconnect: { enabled: opts.reconnect?.enabled ?? true, baseDelayMs: opts.reconnect?.baseDelayMs ?? 1_000, maxDelayMs: opts.reconnect?.maxDelayMs ?? 30_000 },
      suppressSendErrors: true,
    });
    log("connect.start", { url: cfg.wsUrl });
    let watcher: NodeJS.Timeout | undefined;
    try {
      const failFast = new Promise<never>((_, reject) => {
        watcher = setInterval(() => {
          const st: any = client.getConnectionState();
          if (st.status === "disconnected") reject(new PaseoStageError("connect", st.reason ?? "connection failed", { code: "DISCONNECTED" }));
        }, 50);
        watcher.unref?.();
      });
      await withTimeout("connect", t.connect + 1_000, Promise.race([client.connect(), failFast]), {
        what: "WebSocket connect + hello",
        onTimeout: () => { void client.close().catch(() => {}); },
      });
    } catch (err) {
      clearInterval(watcher);
      await withTimeout("close", t.close, client.close()).catch(() => {});
      const e = toStageError("connect", err, secrets);
      log("connect.failed", { stage: e.stage, message: e.message });
      if (opts.diagnoseOnFailure !== false && e.stage !== "auth") {
        const report = await diagnose(cfg, t).catch(() => null);
        if (report) {
          (e as any).diagnosis = report;
          if (report.failedStage) {
            const d = new PaseoStageError(report.failedStage, `${e.message}; probe failed at ${report.failedStage}: ${report.steps.find((s) => !s.ok)?.error ?? ""}`, { code: e.code });
            (d as any).diagnosis = report;
            throw d;
          }
        }
      }
      throw e;
    }
    clearInterval(watcher);
    log("connect.ok");
    const s = new PaseoSession(client, cfg, opts, t);
    s.startTimers();
    return s;
  }

  // ---------------------------------------------------------------- lifecycle

  get isOpen(): boolean {
    return this.state === "open";
  }
  get closeReason(): CloseReason | null {
    return this.reason;
  }
  onClose(cb: (reason: CloseReason) => void): () => void {
    this.closeListeners.add(cb);
    return () => this.closeListeners.delete(cb);
  }

  private log(event: string, extra: Record<string, unknown> = {}): void {
    this.opts.log?.({ at: new Date().toISOString(), event, session: this.id, ...extra });
  }

  private startTimers(): void {
    const idle = this.opts.idleMs ?? 5 * 60_000;
    const max = this.opts.maxMs ?? 30 * 60_000;
    const giveUp = this.opts.reconnect?.giveUpAfterMs ?? 2 * 60_000;
    const tick = setInterval(() => {
      if (this.state !== "open") return;
      const now = Date.now();
      if (max > 0 && now - this.openedAt >= max) return void this.close("max-window");
      if (idle > 0 && now - this.lastActivity >= idle) return void this.close("idle");
      const st: any = this.client.getConnectionState();
      if (st.status === "connected") this.disconnectedSince = null;
      else if (st.status === "disconnected" || st.status === "connecting") {
        this.disconnectedSince ??= now;
        if (giveUp > 0 && now - this.disconnectedSince >= giveUp) void this.close("connection-lost");
      }
    }, Math.max(20, Math.min(1_000, idle > 0 ? idle / 4 : 1_000, max > 0 ? max / 4 : 1_000)));
    tick.unref?.();
    this.timers.push(tick);
  }

  private touch(): void {
    this.lastActivity = Date.now();
  }

  private ensureOpen(): void {
    if (this.state !== "open") throw new SessionClosedError(this.reason ?? "closed");
  }

  private async call<T>(stage: Stage, what: string, fn: () => Promise<T>, ms = this.t.request): Promise<T> {
    this.ensureOpen();
    this.touch();
    try {
      return await withTimeout(stage, ms, fn, { what });
    } catch (err) {
      throw toStageError(stage, err, [this.config.password()]);
    } finally {
      this.touch();
    }
  }

  /** Detach: drop subscriptions, release every lease taken in this session, close the socket. Idempotent. */
  /**
   * Detach the socket. By default every lease taken in this session is released.
   * Pass `{ releaseLeases: false }` for a watchdog teardown: activation state stays in the
   * LeaseBook so a successor session can adopt it and resume from the last cursor.
   */
  async close(reason: CloseReason = "closed", opts: { releaseLeases?: boolean } = {}): Promise<void> {
    if (this.state !== "open") return;
    this.state = "closing";
    this.reason = reason;
    for (const t of this.timers) clearInterval(t);
    for (const s of [...this.subs]) await s.close().catch(() => {});
    if (opts.releaseLeases !== false) {
      for (const id of this.borrowedHere) this.leases.release(id, { cause: reason === "closed" ? "session-closed" : reason });
    }
    this.borrowedHere.clear();
    await withTimeout("close", this.t.close, this.client.close()).catch(() => {});
    this.state = "closed";
    this.log("closed", { reason });
    for (const cb of this.closeListeners) { try { cb(reason); } catch { /* */ } }
  }

  /**
   * RPC liveness probe. Idle chats emit no events, so the watchdog relies on this rather than traffic.
   * The official `createPaseoClient` wrapper does not expose DaemonClient.ping(), so we fall back
   * to a cheap RPC (`hosts.list`) and measure RTT ourselves when `.ping` is missing.
   */
  async ping(timeoutMs = this.t.request): Promise<{ rttMs: number }> {
    const t0 = Date.now();
    const c: any = this.client;
    if (typeof c.ping === "function") {
      const r: any = await this.call("request", "ping", () => c.ping({ timeoutMs }), timeoutMs);
      return { rttMs: Number(r?.rttMs ?? (Date.now() - t0)) };
    }
    await this.call("request", "liveness (hosts.list)", () => c.hosts.list(), timeoutMs);
    return { rttMs: Date.now() - t0 };
  }

  connectionState(): { status: string; reason?: string } {
    const st: any = this.client.getConnectionState();
    return { status: String(st?.status ?? "unknown"), reason: st?.reason ? String(st.reason) : undefined };
  }

  /**
   * Attach already-borrowed chats on a freshly opened session without calling borrow()
   * (which would reset activation). Used by the watchdog after a reconnect.
   */
  adoptBorrowed(): string[] {
    const ids = [...this.leases.borrowedIds()];
    for (const id of ids) this.borrowedHere.add(id);
    return ids;
  }

  // ---------------------------------------------------------------- leases

  /**
   * Borrow a user's chat. Returns a bounded recent-context window (CONTEXT ONLY: never actionable,
   * never routed). Nothing becomes actionable until activate() (or an opted-in auto trigger).
   * Re-borrowing after a release starts over (new context window, not activated).
   */
  async borrow(chatId: string, reason: string, opts: BorrowOptions = {}): Promise<BorrowResult> {
    this.ensureOpen();
    this.touch();
    if (!reason?.trim()) throw new LeaseError("borrow: a reason is required");
    const n = Math.max(0, Math.min(200, opts.contextWindow ?? 20));
    let context: ChatEvent[] = [];
    let contextCursor: Cursor | null = null;
    try {
      const p: any = await this.call("request", "timeline (borrow context)", () =>
        this.client.agents.ref(chatId).timeline.refetch({ direction: "tail", limit: Math.max(1, n), projection: "projected" } as any));
      const page = eventsFromTimelinePage(chatId, p);
      contextCursor = page.endCursor ?? { epoch: "", seq: 0 };
      context = n === 0 ? [] : page.events.slice(-n).map((e) => ({ ...e, context: true, actionable: false }));
    } catch (e: any) {
      if (!/not found/i.test(String(e?.message))) throw e;
      contextCursor = { epoch: "", seq: 0 }; // unknown/new chat: nothing before borrow
    }
    const lease = this.leases.borrow(chatId, { reason, task: opts.task ?? null, contextWindow: n, contextCursor, autoActivate: opts.autoActivate });
    this.borrowedHere.add(chatId);
    this.log("lease.borrow", { chatId, contextItems: context.length });
    return { lease, context };
  }

  /**
   * Start actively receiving notifications for a borrowed chat, from an agent-chosen point.
   * Default `from`: the chat's current tail (only items arriving after now are actionable).
   */
  async activate(chatId: string, opts: { reason: string; from?: Cursor }): Promise<Lease> {
    this.requireBorrowed(chatId, "activate");
    let from = opts.from ?? null;
    if (!from) {
      const p: any = await this.call("request", "timeline (activation point)", () =>
        this.client.agents.ref(chatId).timeline.refetch({ direction: "tail", limit: 1, projection: "projected" } as any));
      from = cursorFromPage(eventsFromTimelinePage(chatId, p));
    }
    const l = this.leases.activate(chatId, { reason: opts.reason, cursor: from });
    this.log("lease.activate", { chatId });
    return l;
  }

  private mentions(text: string): boolean {
    const pats = this.opts.mentionPatterns ?? [new RegExp(BORROWER.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"), "i")];
    return !!text && pats.some((re) => re.test(text));
  }

  /** Mark an event actionable/context per the lease; apply opted-in auto-activation triggers. */
  private classify(ev: ChatEvent): ChatEvent {
    const lease = this.leases.get(ev.chatId);
    if (!lease || lease.borrowedBy === null) return { ...ev, actionable: false };
    if (ev.kind === "timeline") {
      let actionable = isActionable(lease, { epoch: ev.epoch, seq: ev.seq, timestamp: ev.timestamp });
      const afterContext = !lease.contextCursor || ev.seq > lease.contextCursor.seq || (lease.contextCursor.epoch !== "" && ev.epoch !== lease.contextCursor.epoch);
      if (!actionable && afterContext && lease.autoActivate?.onMention && !ev.replayed && (ev.itemType === "assistant_message" || ev.itemType === "notification" || ev.itemType === "user_message") && this.mentions(String(ev.item?.text ?? ev.item?.message ?? ""))) {
        this.leases.activate(ev.chatId, { reason: "auto: message addressed to me", cursor: { epoch: ev.epoch, seq: ev.seq - 1 } });
        actionable = true;
      }
      return { ...ev, actionable };
    }
    if (ev.kind === "turn" && ev.phase !== "started" && this.ownPrompts.has(ev.chatId)) {
      this.ownPrompts.delete(ev.chatId);
      if (!lease.activatedAt && lease.autoActivate?.onOwnPromptFinish) {
        this.leases.activate(ev.chatId, { reason: "auto: finish of a prompt I sent", cursor: null });
        return { ...ev, actionable: true };
      }
    }
    const fresh = this.leases.get(ev.chatId);
    const actionable = !!fresh?.activatedAt && (!("timestamp" in ev) || !ev.timestamp || ev.timestamp >= fresh.activatedAt);
    return { ...ev, actionable };
  }

  /** Give the chat back to the user: closes its subscriptions and releases the lease. */
  async release(chatId: string): Promise<Lease | null> {
    this.touch();
    for (const s of [...this.subs]) if (s.chatId === chatId) await s.close();
    this.borrowedHere.delete(chatId);
    const l = this.leases.release(chatId, { cause: "released" });
    this.log("lease.release", { chatId });
    return l;
  }

  borrowed(): Lease[] {
    return [...this.leases.read().values()].filter((l) => l.borrowedBy !== null);
  }

  private requireBorrowed(chatId: string, action: string): void {
    if (!this.leases.isBorrowed(chatId)) {
      throw new PaseoStageError("write-guard", `${action} refused: chat ${chatId.slice(0, 8)} is the user's and not borrowed (call borrow(chatId, reason) first)`, { retryable: false, code: "NOT_BORROWED" });
    }
  }

  private requireWrites(action: string): void {
    if (!this.allowWrites) {
      throw new PaseoStageError("write-guard", `${action} refused: session opened read-only (allowWrites: false)`, { retryable: false, code: "READ_ONLY" });
    }
  }

  // ---------------------------------------------------------------- reads (metadata only, any chat)

  /** All chats (metadata only), paging through the directory. Every chat is owner "user". */
  async listChats(opts: { includeArchived?: boolean; includeBackground?: boolean; pageSize?: number; max?: number } = {}): Promise<ChatSummary[]> {
    const borrowed = this.leases.borrowedIds();
    const out: ChatSummary[] = [];
    let cursor: string | null = null;
    const pageSize = opts.pageSize ?? 100;
    for (let i = 0; i < 1000; i++) {
      const res: any = await this.call("request", "agents.list", () =>
        this.client.agents.list({
          ...(opts.includeBackground ? { includeBackground: true } : {}),
          filter: { includeArchived: opts.includeArchived === true, ...(opts.includeBackground ? { includeBackground: true } : {}) },
          sort: [{ key: "updated_at", direction: "desc" }],
          page: { limit: pageSize, ...(cursor ? { cursor } : {}) },
        } as any),
      );
      for (const e of res.entries ?? []) out.push(toChat(e.agent ?? e, borrowed));
      if (opts.max && out.length >= opts.max) return out.slice(0, opts.max);
      if (!res.pageInfo?.hasMore || !res.pageInfo?.nextCursor) break;
      cursor = res.pageInfo.nextCursor;
    }
    return out;
  }

  /** One chat's current snapshot (metadata only), or null if it does not exist. */
  async getChat(chatId: string): Promise<ChatSummary | null> {
    try {
      const r: any = await this.call("request", "agents.refresh", () => this.client.agents.ref(chatId).refresh());
      return r?.agent ? toChat(r.agent, this.leases.borrowedIds()) : null;
    } catch (e: any) {
      if (/not found/i.test(String(e?.message))) return null;
      throw e;
    }
  }

  async listWorkspaces(): Promise<WorkspaceSummary[]> {
    const r: any = await this.call("request", "workspaces.list", () => this.client.workspaces.list({} as any));
    return (r.entries ?? []).map(toWorkspace);
  }

  async listProjects(): Promise<any[]> {
    const r: any = await this.call("request", "projects.list", () => this.client.projects.list());
    return r.projects ?? [];
  }

  async listHosts(): Promise<any> {
    return this.call("request", "hosts.list", () => (this.client.hosts as any).list());
  }

  async listProviders(): Promise<{ provider: string; available: boolean }[]> {
    const r: any = await this.call("request", "providers.listAvailable", () => this.client.providers.listAvailable());
    return (r.providers ?? []).map((p: any) => ({ provider: String(p.provider), available: p.available === true }));
  }

  // ---------------------------------------------------------------- borrowed-only reads

  /** Timeline page of a BORROWED chat. Default: the latest `limit` rows. */
  async timeline(chatId: string, opts: { after?: Cursor; limit?: number } = {}): Promise<{ events: ChatEvent[]; endCursor: Cursor | null; reset: boolean }> {
    this.requireBorrowed(chatId, "timeline");
    const limit = opts.limit ?? 50;
    const payload = await this.call("request", "timeline.refetch", () =>
      this.client.agents.ref(chatId).timeline.refetch(
        (opts.after ? { direction: "after", cursor: opts.after, limit, projection: "projected" } : { direction: "tail", limit, projection: "projected" }) as any,
      ),
    );
    const page = eventsFromTimelinePage(chatId, payload);
    // Prior history is visible but never actionable unless after the activation point.
    return { ...page, events: page.events.map((e) => ({ ...e, actionable: isActionable(this.leases.get(chatId), { epoch: (e as any).epoch, seq: (e as any).seq, timestamp: (e as any).timestamp }) })) };
  }

  /**
   * Live events of a BORROWED chat over the session WebSocket. If `cursor` is given, rows after it
   * are replayed first (resume across sessions). After a reconnect the SDK restores the subscription
   * and missed rows are replayed from the last delivered cursor, deduplicated by seq.
   */
  subscribe(chatId: string, handler: (ev: ChatEvent) => void, opts: { cursor?: Cursor | null } = {}): EventSubscription {
    this.ensureOpen();
    this.requireBorrowed(chatId, "subscribe");
    this.touch();
    let cursor: Cursor | null = opts.cursor ?? null;
    let closed = false;
    let queue: Promise<void> = Promise.resolve();
    const deliver = (ev: ChatEvent) => {
      if (closed) return;
      if (ev.kind === "timeline") {
        if (cursor && ev.epoch === cursor.epoch && ev.seq <= cursor.seq) return; // dedupe replays
        cursor = { epoch: ev.epoch, seq: ev.seq };
      }
      this.touch();
      try { handler(this.classify(ev)); } catch (e) { this.log("handler.error", { chatId, message: String((e as any)?.message ?? e) }); }
    };
    let emptyAtBaseline = false;
    const catchUp = async () => {
      if (!cursor && emptyAtBaseline) {
        // The chat was empty when we baselined: everything in it now is new to us.
        const p: any = await this.call("subscribe", "timeline catch-up (from start)", () =>
          this.client.agents.ref(chatId).timeline.refetch({ direction: "tail", limit: 200, projection: "projected" } as any), this.t.subscribe);
        const page = eventsFromTimelinePage(chatId, p);
        for (const ev of page.events) deliver(ev);
        cursor = cursorFromPage(page);
        emptyAtBaseline = false;
        return;
      }
      if (!cursor) {
        // Baseline at the current tail so later gaps can be filled without replaying history.
        const p: any = await this.call("subscribe", "timeline baseline", () =>
          this.client.agents.ref(chatId).timeline.refetch({ direction: "tail", limit: 1, projection: "projected" } as any), this.t.subscribe);
        const page = eventsFromTimelinePage(chatId, p);
        cursor = cursorFromPage(page);
        emptyAtBaseline = cursor.seq === 0 && page.events.length === 0;
        return;
      }
      const resume: Cursor = cursor;
      let delivered = 0;
      for (let i = 0; i < 50 && !closed; i++) {
        const from: Cursor = cursor;
        const p: any = await this.call("subscribe", "timeline catch-up", () =>
          this.client.agents.ref(chatId).timeline.refetch({ direction: "after", cursor: from, limit: 200, projection: "projected" } as any), this.t.subscribe);
        const page = eventsFromTimelinePage(chatId, p);
        if (page.reset) {
          deliver({ kind: "reset", chatId, epoch: page.endCursor?.epoch ?? cursorFromPage(page).epoch });
          // Don't silently skip entries: a reset/stale after-cursor must still deliver items after `from`.
          const newer = eventsAfterCursor(page.events, resume);
          for (const ev of newer) { deliver(ev); delivered += 1; }
          cursor = cursorFromPage(page);
          if (newer.length) return;
          break;
        }
        for (const ev of eventsAfterCursor(page.events, resume)) { deliver(ev); delivered += 1; }
        if (page.endCursor && (!cursor || page.endCursor.seq > cursor.seq || page.endCursor.epoch !== cursor.epoch)) cursor = page.endCursor;
        if (page.events.length < 200) break;
      }
      // Safety net: if "after" returned nothing (or a reset without entries), scan a bounded tail
      // and deliver anything strictly after `from` so a reconnect gap cannot be missed.
      if (delivered === 0 && !closed) {
        const p: any = await this.call("subscribe", "timeline catch-up (tail filter)", () =>
          this.client.agents.ref(chatId).timeline.refetch({ direction: "tail", limit: 200, projection: "projected" } as any), this.t.subscribe);
        const page = eventsFromTimelinePage(chatId, p);
        for (const ev of eventsAfterCursor(page.events, resume)) deliver(ev);
        cursor = cursorFromPage(page);
      }
    };
    const sdkSub: any = this.client.agents.ref(chatId).timeline.subscribe((raw: any) => {
      const ev = normalizeStreamEvent(raw);
      if (!ev) return;
      if (ev.kind === "restored") {
        deliver(ev);
        queue = queue.then(catchUp).catch((e) => deliver({ kind: "error", chatId, error: String(e?.message ?? e) }));
        return;
      }
      if (ev.kind === "reset") {
        deliver(ev);
        // Keep the last cursor and catch up (after-cursor + tail filter) so a replacement
        // during a reconnect cannot silently skip items that arrived in the gap.
        emptyAtBaseline = false;
        queue = queue.then(catchUp).catch(() => {});
        return;
      }
      // Live events are delivered in order after any pending catch-up.
      queue = queue.then(() => deliver(ev));
    });
    const ready = (async () => {
      try {
        await this.call("subscribe", "timeline.subscribe", () => sdkSub.ready, this.t.subscribe);
        await (queue = queue.then(catchUp));
      } catch (e) {
        await sub.close();
        throw e;
      }
    })();
    ready.catch(() => {});
    const sub: EventSubscription = {
      chatId,
      ready,
      cursor: () => cursor,
      close: async () => {
        if (closed) return;
        closed = true;
        this.subs.delete(sub);
        try { await withTimeout("close", this.t.close, Promise.resolve(sdkSub.release?.() ?? sdkSub())); } catch { /* */ }
      },
    };
    this.subs.add(sub);
    return sub;
  }

  // ---------------------------------------------------------------- guarded writes

  /** Send a prompt to a BORROWED chat. Default activeTurnBehavior "steer" (never interrupts silently). */
  async sendMessage(chatId: string, text: string, opts: { activeTurnBehavior?: "steer" | "interrupt" | "queue" } = {}): Promise<void> {
    this.requireWrites("sendMessage");
    this.requireBorrowed(chatId, "sendMessage");
    this.ownPrompts.add(chatId);
    await this.call("request", "agent.send", () => this.client.agents.ref(chatId).send(text, { activeTurnBehavior: opts.activeTurnBehavior ?? "steer" } as any));
  }

  async respondToPermission(chatId: string, requestId: string, response: any): Promise<void> {
    this.requireWrites("respondToPermission");
    this.requireBorrowed(chatId, "respondToPermission");
    await this.call("request", "agent.respondToPermission", () => this.client.agents.ref(chatId).respondToPermission({ requestId, response }));
  }

  async archiveChat(chatId: string): Promise<{ archivedAt: string }> {
    this.requireWrites("archiveChat");
    this.requireBorrowed(chatId, "archiveChat");
    return this.call("request", "agent.archive", () => this.client.agents.ref(chatId).archive());
  }

  /**
   * Create a new chat (agent). It belongs to the user like every other chat; the session borrows it
   * immediately (`reason` required) so it can follow and drive it. A parent, if given, must be borrowed.
   */
  async createAgent(opts: {
    provider: string; // "provider/model"
    cwd: string;
    reason: string;
    title?: string;
    modeId?: string;
    prompt?: string;
    parentId?: string;
    labels?: Record<string, string>;
    systemPrompt?: string;
  }): Promise<ChatSummary> {
    this.requireWrites("createAgent");
    if (!opts.reason?.trim()) throw new LeaseError("createAgent: reason required (the new chat is borrowed on creation)");
    if (opts.parentId) this.requireBorrowed(opts.parentId, "createAgent(parent)");
    const h: any = await this.call("request", "agents.create", () =>
      this.client.agents.create({
        config: { provider: opts.provider, ...(opts.modeId ? { modeId: opts.modeId } : {}), ...(opts.systemPrompt ? { systemPrompt: opts.systemPrompt } : {}) },
        cwd: opts.cwd,
        ...(opts.title ? { title: opts.title } : {}),
        ...(opts.prompt ? { prompt: opts.prompt } : {}),
        ...(opts.parentId ? { parent: opts.parentId } : {}),
        ...(opts.labels ? { labels: opts.labels } : {}),
      } as any),
    );
    // A chat we created is work we assigned: borrow it and activate from its very start.
    this.leases.borrow(h.id, { reason: opts.reason, contextWindow: 0, contextCursor: { epoch: "", seq: 0 } });
    this.borrowedHere.add(h.id);
    this.leases.activate(h.id, { reason: "created by this session", cursor: { epoch: "", seq: 0 } });
    return toChat(h.current() ?? { id: h.id }, this.leases.borrowedIds());
  }

  /** Open (or create) a workspace for a local directory. */
  async openWorkspace(cwd: string): Promise<WorkspaceSummary> {
    this.requireWrites("openWorkspace");
    const h: any = await this.call("request", "workspaces.open", () => this.client.workspaces.open(cwd));
    return toWorkspace(h.current() ?? { id: h.id });
  }

  /** Escape hatch: the underlying SDK client (bypasses lease/write guards; use deliberately). */
  get sdk(): PaseoClient {
    this.ensureOpen();
    return this.client;
  }
}

export type { DiagnoseReport };
