/**
 * Keeps a wanted session alive: if the WebSocket drops, or no event and no successful
 * ping/RPC heartbeat arrives for `staleMs` (default 30s), tear down and reconnect with
 * exponential backoff + jitter (cap 60s), unlimited retries while the session is wanted.
 *
 * Reconnects open a fresh client, adopt existing leases (activation is preserved; borrow()
 * is not repeated), and re-subscribe from the last seen cursor. Catch-up after the cursor is
 * classified as usual: items after the activation point are actionable; earlier history is not.
 *
 * Does not modify source at runtime. Repeated non-network failures (same exception three times)
 * are logged as a `fault` (with stack) and the next attempt still uses a fresh client.
 */
import { appendFileSync, mkdirSync } from "node:fs";
import { dirname } from "node:path";
import { homedir } from "node:os";
import { join } from "node:path";
import { redact, toStageError, PaseoStageError } from "./errors.ts";
import { withTimeout } from "./timeouts.ts";
import type { ChatEvent, Cursor } from "./events.ts";
import type { CloseReason, EventSubscription, PaseoSession } from "./session.ts";

export const DEFAULT_STALE_MS = 30_000;
export const DEFAULT_ATTEMPT_TIMEOUT_MS = 15_000;
export const DEFAULT_PING_INTERVAL_MS = 10_000;
export const DEFAULT_BACKOFF_BASE_MS = 1_000;
export const DEFAULT_BACKOFF_MAX_MS = 60_000;
export const FAULT_THRESHOLD = 3;

export function defaultWatchdogLogFile(): string {
  return join(homedir(), ".local/state/paseo-ai/watchdog.log");
}

export interface WatchdogClock {
  now(): number;
  sleep(ms: number): Promise<void>;
}

export const systemClock: WatchdogClock = {
  now: () => Date.now(),
  sleep: (ms) => new Promise((r) => {
    const t = setTimeout(r, ms);
    t.unref?.();
  }),
};

/** Equal-jitter exponential backoff, capped at `maxMs`. `attempt` is 0-based. */
export function backoffDelay(attempt: number, opts: { baseMs?: number; maxMs?: number; random?: () => number } = {}): number {
  const base = opts.baseMs ?? DEFAULT_BACKOFF_BASE_MS;
  const max = opts.maxMs ?? DEFAULT_BACKOFF_MAX_MS;
  const random = opts.random ?? Math.random;
  const exp = Math.min(max, base * 2 ** Math.max(0, attempt));
  return Math.min(max, Math.floor(exp / 2 + random() * (exp / 2)));
}

export type FaultClass = "network" | "timeout" | "auth" | "application";

export interface ClassifiedError {
  class: FaultClass;
  /** Identity of the exception for "same failure three times" counting. */
  key: string;
  retryable: boolean;
  name: string;
  message: string;
  stage?: string;
  code?: string;
  stack?: string;
}

const NETWORK_CODES = new Set([
  "ECONNREFUSED", "ECONNRESET", "ENOTFOUND", "EAI_AGAIN", "EPIPE", "ETIMEDOUT",
  "EHOSTUNREACH", "ENETUNREACH", "ECONNABORTED", "UND_ERR_CONNECT_TIMEOUT", "DISCONNECTED",
]);
const NETWORK_STAGES = new Set(["dns", "tcp", "tls", "http", "connect", "close"]);

export function classifyError(err: unknown): ClassifiedError {
  const raw = err as any;
  const e = err instanceof PaseoStageError ? err : toStageError("session", err);
  const name = err instanceof PaseoStageError ? e.name : String(raw?.name ?? e.name);
  const message = e.message;
  const code = e.code;
  const stage = e.stage;
  const stack = typeof raw?.stack === "string" ? String(raw.stack) : e.stack;
  if (name === "PaseoTimeoutError" || code === "ETIMEDOUT" || /timed out after/i.test(message)) {
    const net = NETWORK_STAGES.has(stage) || stage === "subscribe";
    return { class: net ? "timeout" : "timeout", key: `timeout:${stage ?? ""}:${code ?? ""}`, retryable: true, name, message, stage, code, stack };
  }
  if (stage === "auth" || /authentication failed|incorrect password|unauthori[sz]ed/i.test(message)) {
    return { class: "auth", key: "auth", retryable: false, name, message, stage, code, stack };
  }
  const net = NETWORK_STAGES.has(stage) || (code != null && NETWORK_CODES.has(code)) ||
    /socket|ECONN|ENOTFOUND|network|disconnected|connection (lost|closed|reset|refused)|websocket|EPIPE/i.test(message);
  if (net) return { class: "network", key: `network:${code || stage || name}`, retryable: true, name, message, stage, code, stack };
  return { class: "application", key: `${name}:${code ?? ""}:${message.slice(0, 120)}`, retryable: e.retryable, name, message, stage, code, stack };
}

function isNetworkish(c: ClassifiedError): boolean {
  return c.class === "network" || c.class === "timeout";
}

export interface FollowedChat {
  chatId: string;
  handler: (ev: ChatEvent) => void;
  cursor: Cursor | null;
}

export interface SessionWatchdogOptions {
  /** Open a brand-new session (fresh SDK client). Called on every connect/reconnect attempt. */
  open: () => Promise<PaseoSession>;
  staleMs?: number;
  attemptTimeoutMs?: number;
  pingIntervalMs?: number;
  backoff?: { baseMs?: number; maxMs?: number; random?: () => number };
  logFile?: string | null;
  /** Extra sink (tests). Already-redacted entries only. */
  log?: (entry: Record<string, unknown>) => void;
  clock?: WatchdogClock;
  secrets?: () => Array<string | null | undefined>;
  /** Test seam: run after a teardown and before the next open (e.g. emit events during a gap). */
  onGap?: () => Promise<void>;
}

export type WatchdogLogEntry = Record<string, unknown> & { at: string; event: string };

export class SessionWatchdog {
  private readonly opts: SessionWatchdogOptions;
  private readonly clock: WatchdogClock;
  private readonly followed = new Map<string, FollowedChat>();
  private wanted = false;
  private loopDone: Promise<void> | null = null;
  private resolveReady: (() => void) | null = null;
  private rejectReady: ((e: unknown) => void) | null = null;
  private ready = this.resetReady();
  private wake: (() => void) | null = null;
  private session: PaseoSession | null = null;
  private lastAlive = 0;
  private consecutive: { key: string; count: number } = { key: "", count: 0 };
  private attempt = 0;
  /** Causes waiting to be applied as the next reconnect's `cause`. */
  private pendingCause: string | null = null;

  constructor(opts: SessionWatchdogOptions) {
    this.opts = opts;
    this.clock = opts.clock ?? systemClock;
  }

  get current(): PaseoSession | null {
    return this.session;
  }
  get isWanted(): boolean {
    return this.wanted;
  }

  /** Wait until a session is open (used when adding a chat mid-reconnect). */
  async whenOpen(timeoutMs = 30_000): Promise<PaseoSession> {
    const t0 = this.clock.now();
    while (this.wanted) {
      if (this.session?.isOpen) return this.session;
      if (timeoutMs > 0 && this.clock.now() - t0 > timeoutMs) break;
      await this.wait(Math.min(100, Math.max(10, timeoutMs ? timeoutMs / 30 : 100)));
    }
    throw new Error("watchdog has no open session");
  }

  private resetReady(): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      this.resolveReady = resolve;
      this.rejectReady = reject;
    });
  }

  private secrets(): Array<string | null | undefined> {
    const fromOpts = this.opts.secrets?.() ?? [];
    try { fromOpts.push(this.session?.config.password() ?? null); } catch { /* */ }
    return fromOpts;
  }

  private redactText(s: string): string {
    return redact(s, this.secrets());
  }

  private writeLog(entry: Record<string, unknown>): void {
    const at = typeof entry.at === "string" ? entry.at : new Date(this.clock.now()).toISOString();
    const safe: WatchdogLogEntry = { ...entry, at, event: String(entry.event ?? "log") };
    for (const [k, v] of Object.entries(safe)) {
      if (typeof v === "string") (safe as any)[k] = this.redactText(v);
    }
    this.opts.log?.(safe);
    const file = this.opts.logFile === null ? null : (this.opts.logFile ?? defaultWatchdogLogFile());
    if (!file) return;
    try {
      mkdirSync(dirname(file), { recursive: true });
      appendFileSync(file, JSON.stringify(safe) + "\n");
    } catch { /* never throw from logging */ }
  }

  /**
   * Follow a borrowed+activated (or soon-to-be) chat: subscribe now if a session is up, and
   * re-subscribe from the last cursor after every reconnect. The handler is the caller's.
   */
  follow(chatId: string, handler: (ev: ChatEvent) => void, opts: { cursor?: Cursor | null } = {}): EventSubscription | null {
    const rec: FollowedChat = this.followed.get(chatId) ?? { chatId, handler, cursor: opts.cursor ?? null };
    rec.handler = handler;
    if (opts.cursor !== undefined) rec.cursor = opts.cursor;
    this.followed.set(chatId, rec);
    return this.session ? this.subscribeOne(this.session, rec) : null;
  }

  unfollow(chatId: string): void {
    this.followed.delete(chatId);
  }

  private subscribeOne(session: PaseoSession, rec: FollowedChat): EventSubscription {
    const sub = session.subscribe(rec.chatId, (ev) => {
      this.lastAlive = this.clock.now();
      if (ev.kind === "timeline") rec.cursor = { epoch: ev.epoch, seq: ev.seq };
      rec.handler(ev);
    }, { cursor: rec.cursor });
    return sub;
  }

  private async attach(session: PaseoSession): Promise<void> {
    session.adoptBorrowed();
    for (const rec of this.followed.values()) {
      const sub = this.subscribeOne(session, rec);
      await withTimeout("subscribe", this.opts.attemptTimeoutMs ?? DEFAULT_ATTEMPT_TIMEOUT_MS, sub.ready, { what: `re-subscribe ${rec.chatId.slice(0, 8)}` });
    }
    session.onClose((reason) => {
      if (!this.wanted) return;
      if (reason === "closed") return; // planned stop/teardown
      this.pendingCause ??= `session-close:${reason}`;
      this.poke();
    });
  }

  /** Start the reconnect loop. Resolves once the first session is up and followed chats are subscribed. */
  async start(): Promise<PaseoSession> {
    if (!this.wanted) {
      this.wanted = true;
      this.ready = this.resetReady();
      this.loopDone = this.runLoop().catch((e) => {
        this.writeLog({ event: "loop.exit", result: "error", message: this.redactText(String((e as any)?.message ?? e)) });
      });
    }
    await this.ready;
    if (!this.session) throw new Error("watchdog start failed");
    return this.session;
  }

  /** Stop the loop, close the session, and (by default) release leases. */
  async stop(opts: { releaseLeases?: boolean } = {}): Promise<void> {
    this.wanted = false;
    this.poke();
    if (this.session?.isOpen) await this.session.close("closed", { releaseLeases: opts.releaseLeases !== false }).catch(() => {});
    this.session = null;
    this.resolveReady?.();
    if (this.loopDone) await this.loopDone.catch(() => {});
    this.loopDone = null;
    this.writeLog({ event: "stop", result: "ok" });
  }

  /** Test hook / SIGUSR1: tear the current socket down and reconnect without releasing leases. */
  async forceReconnect(cause = "forced"): Promise<void> {
    this.pendingCause = cause;
    if (this.session?.isOpen) await this.session.close("connection-lost", { releaseLeases: false }).catch(() => {});
    this.session = null;
    this.poke();
  }

  private poke(): void {
    const w = this.wake;
    this.wake = null;
    w?.();
  }

  private async wait(ms: number): Promise<void> {
    if (ms <= 0 || !this.wanted) return;
    await Promise.race([
      this.clock.sleep(ms),
      new Promise<void>((r) => { this.wake = r; }),
    ]);
    this.wake = null;
  }

  private async runLoop(): Promise<void> {
    let first = true;
    while (this.wanted) {
      const cause = this.pendingCause ?? (first ? "start" : "reconnect");
      this.pendingCause = null;
      const attempt = this.attempt;
      this.writeLog({ event: "reconnect", attempt, cause, result: "start" });
      const t0 = this.clock.now();
      try {
        const timeout = this.opts.attemptTimeoutMs ?? DEFAULT_ATTEMPT_TIMEOUT_MS;
        const session = await withTimeout("connect", timeout, this.opts.open, { what: "watchdog session open" });
        await this.attach(session);
        this.session = session;
        this.lastAlive = this.clock.now();
        this.attempt = 0;
        this.consecutive = { key: "", count: 0 };
        this.writeLog({ event: "reconnect", attempt, cause, result: "ok", ms: this.clock.now() - t0 });
        if (first) { first = false; this.resolveReady?.(); }
        await this.guard(session);
      } catch (err) {
        const classified = classifyError(err);
        const message = this.redactText(classified.message);
        const stack = classified.stack ? this.redactText(classified.stack) : undefined;
        this.writeLog({
          event: "reconnect",
          attempt,
          cause,
          result: "fail",
          class: classified.class,
          name: classified.name,
          message,
          stage: classified.stage,
          code: classified.code,
          ms: this.clock.now() - t0,
        });
        if (this.session?.isOpen) await this.session.close("error", { releaseLeases: false }).catch(() => {});
        this.session = null;
        if (!isNetworkish(classified)) {
          const c = this.consecutive.key === classified.key ? this.consecutive.count + 1 : 1;
          this.consecutive = { key: classified.key, count: c };
          if (c >= FAULT_THRESHOLD) {
            this.writeLog({
              event: "fault",
              attempt,
              cause,
              result: "fresh-client",
              count: c,
              key: classified.key,
              name: classified.name,
              message,
              stack,
              class: classified.class,
            });
            this.consecutive = { key: "", count: 0 };
          }
        } else {
          this.consecutive = { key: "", count: 0 };
        }
        if (!this.wanted) break;
        try { await this.opts.onGap?.(); } catch { /* test seam must not kill the loop */ }
        const delay = backoffDelay(this.attempt, this.opts.backoff);
        this.attempt += 1;
        this.writeLog({ event: "backoff", attempt: this.attempt, cause, result: "wait", backoffMs: delay });
        await this.wait(delay);
      }
    }
  }

  private async guard(session: PaseoSession): Promise<void> {
    const staleMs = this.opts.staleMs ?? DEFAULT_STALE_MS;
    const pingEvery = this.opts.pingIntervalMs ?? DEFAULT_PING_INTERVAL_MS;
    const attemptMs = this.opts.attemptTimeoutMs ?? DEFAULT_ATTEMPT_TIMEOUT_MS;
    while (this.wanted && session.isOpen) {
      const tick = Math.min(pingEvery, Math.max(20, Math.floor(staleMs / 3)));
      await this.wait(tick);
      if (!this.wanted) return;
      if (!session.isOpen) {
        this.pendingCause ??= "socket-drop";
        throw toStageError("session", new Error(`session closed (${session.closeReason ?? "unknown"})`));
      }
      const st = session.connectionState();
      if (st.status !== "connected" && st.status !== "ok") {
        this.pendingCause = `socket-drop:${st.status}`;
        throw toStageError("connect", new Error(`connection ${st.status}${st.reason ? `: ${st.reason}` : ""}`));
      }
      const idle = this.clock.now() - this.lastAlive;
      if (idle > staleMs) {
        this.pendingCause = "stale";
        throw toStageError("session", new Error(`no event or heartbeat for ${idle}ms (staleMs=${staleMs})`));
      }
      // Always probe: an idle chat legitimately emits no events.
      try {
        await session.ping(attemptMs);
        this.lastAlive = this.clock.now();
      } catch (err) {
        this.pendingCause = "ping-failed";
        throw err;
      }
    }
    if (this.wanted && !session.isOpen) {
      this.pendingCause ??= `socket-drop:${session.closeReason ?? "closed"}`;
      throw toStageError("session", new Error(`session closed (${session.closeReason ?? "unknown"})`));
    }
  }
}

export function appendJsonLine(file: string, value: unknown): void {
  mkdirSync(dirname(file), { recursive: true });
  appendFileSync(file, JSON.stringify(value) + "\n");
}
