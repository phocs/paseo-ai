import { mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { dirname } from "node:path";

/**
 * Lease model. EVERY chat belongs to the user. paseo-agent never owns a chat; it only
 * borrows one for a task and gives it back. Only while a chat is borrowed may a session fetch its
 * timeline, subscribe to its live events, or write to it. Closing a session (explicitly or by TTL)
 * releases everything it borrowed.
 *
 * The lease book is its own small file (state/leases.json), re-read on every access, so a CLI
 * `lease borrow|release` in another process is seen by a running session on its next tick.
 */
export const OWNER = "user" as const;
/** The agent's name in leases (borrowedBy). Set PASEO_AGENT_NAME to identify your agent. */
export const BORROWER: string = process.env.PASEO_AGENT_NAME || "paseo-agent";
export type Borrower = string;

export interface Lease {
  chatId: string;
  owner: typeof OWNER;
  borrowedBy: Borrower | null; // null = back in the user's pool
  borrowedAt: string | null; // last time it was borrowed
  releasedAt: string | null; // last time it was released (null while borrowed and never released)
  /** Size of the recent-context window fetched at borrow (context only, never actionable). */
  contextWindow: number | null;
  /** Timeline tail at borrow time: everything at/before it is context, never processed as actionable. */
  contextCursor: { epoch: string; seq: number } | null;
  /** Set by activate() (or an opted-in auto trigger). Until then nothing is routed/actionable. */
  activatedAt: string | null;
  activationCursor: { epoch: string; seq: number } | null;
  activationReason: string | null;
  /** Opt-in automatic activation triggers. */
  autoActivate: { onMention: boolean; onOwnPromptFinish: boolean };
  reason: string | null; // why it was (last) borrowed
  task: string | null; // optional task tag
  releaseCause: string | null; // "released" | "session-closed" | "ttl" | "chat-removed" | "migrated" ...
}

interface LeaseFile {
  version: 1;
  savedAt: string;
  leases: Record<string, Lease>;
}

export class LeaseError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "LeaseError";
  }
}

export class LeaseBook {
  readonly path: string | null;
  private mem = new Map<string, Lease>();

  constructor(path: string | null = null) {
    this.path = path;
  }

  /** Fresh read (file) or the in-memory map (path=null, tests). */
  read(): Map<string, Lease> {
    if (!this.path) return new Map([...this.mem].map(([k, v]) => [k, { ...v }]));
    try {
      const f = JSON.parse(readFileSync(this.path, "utf8")) as LeaseFile;
      return new Map(Object.entries(f.leases ?? {}));
    } catch {
      return new Map();
    }
  }

  private write(m: Map<string, Lease>, now: string): void {
    if (!this.path) {
      this.mem = new Map([...m].map(([k, v]) => [k, { ...v }]));
      return;
    }
    mkdirSync(dirname(this.path), { recursive: true });
    const tmp = `${this.path}.tmp-${process.pid}`;
    const f: LeaseFile = { version: 1, savedAt: now, leases: Object.fromEntries(m) };
    writeFileSync(tmp, JSON.stringify(f, null, 2), { mode: 0o600 });
    renameSync(tmp, this.path);
  }

  get(chatId: string): Lease | undefined {
    return this.read().get(chatId);
  }

  borrowedIds(): Set<string> {
    const s = new Set<string>();
    for (const l of this.read().values()) if (l.borrowedBy === BORROWER) s.add(l.chatId);
    return s;
  }

  isBorrowed(chatId: string): boolean {
    return this.get(chatId)?.borrowedBy === BORROWER;
  }

  /** Mark a chat in use by paseo-agent. A reason is mandatory: borrowing must be deliberate. */
  borrow(chatId: string, opts: { reason: string; task?: string | null; now?: string; contextWindow?: number | null; contextCursor?: { epoch: string; seq: number } | null; autoActivate?: Partial<Lease["autoActivate"]> }): Lease {
    if (!chatId) throw new LeaseError("borrow: chatId required");
    const reason = (opts.reason ?? "").trim();
    if (!reason) throw new LeaseError("borrow: a reason is required (why paseo-agent needs this chat)");
    const now = opts.now ?? new Date().toISOString();
    const m = this.read();
    const prev = m.get(chatId);
    if (prev?.borrowedBy === BORROWER) {
      // Already borrowed: refresh reason/task, keep the original borrowedAt.
      const l = { ...prev, reason, task: opts.task ?? prev.task };
      m.set(chatId, l);
      this.write(m, now);
      return l;
    }
    const l: Lease = {
      chatId,
      owner: OWNER,
      borrowedBy: BORROWER,
      borrowedAt: now,
      contextWindow: opts.contextWindow ?? null,
      contextCursor: opts.contextCursor ?? null,
      // A fresh borrow always starts NOT activated (re-borrow resets activation).
      activatedAt: null,
      activationCursor: null,
      activationReason: null,
      autoActivate: { onMention: opts.autoActivate?.onMention === true, onOwnPromptFinish: opts.autoActivate?.onOwnPromptFinish === true },
      releasedAt: prev?.releasedAt ?? null,
      reason,
      task: opts.task ?? null,
      releaseCause: null,
    };
    m.set(chatId, l);
    this.write(m, now);
    return l;
  }

  /** Return a chat to the user's pool. No-op (returns null) if it was not borrowed. */
  release(chatId: string, opts: { now?: string; cause?: string } = {}): Lease | null {
    const now = opts.now ?? new Date().toISOString();
    const m = this.read();
    const prev = m.get(chatId);
    if (!prev || prev.borrowedBy !== BORROWER) return null;
    const l: Lease = { ...prev, borrowedBy: null, releasedAt: now, releaseCause: opts.cause ?? "released" };
    m.set(chatId, l);
    this.write(m, now);
    return l;
  }

  /** Release everything currently borrowed (session close / TTL). Returns released ids. */
  releaseAll(opts: { now?: string; cause?: string } = {}): string[] {
    const now = opts.now ?? new Date().toISOString();
    const m = this.read();
    const out: string[] = [];
    for (const [id, l] of m) {
      if (l.borrowedBy !== BORROWER) continue;
      m.set(id, { ...l, borrowedBy: null, releasedAt: now, releaseCause: opts.cause ?? "session-closed" });
      out.push(id);
    }
    if (out.length) this.write(m, now);
    return out;
  }

  /** Import a historical lease verbatim (migration). */
  /** Record the context cursor learned after borrow(). */
  setContextCursor(chatId: string, cursor: { epoch: string; seq: number } | null, now: string = new Date().toISOString()): void {
    this.patchBorrowed(chatId, { contextCursor: cursor }, now);
  }

  /**
   * Start actively receiving notifications for a borrowed chat from an agent-chosen point.
   * Items after `cursor` (default: the context cursor) become actionable.
   */
  activate(chatId: string, opts: { reason: string; cursor?: { epoch: string; seq: number } | null; now?: string }): Lease {
    const reason = (opts.reason ?? "").trim();
    if (!reason) throw new LeaseError("activate: a reason is required");
    const now = opts.now ?? new Date().toISOString();
    const l = this.patchBorrowed(chatId, {}, now);
    if (!l) throw new LeaseError(`activate: chat ${chatId} is not borrowed`);
    return this.patchBorrowed(chatId, { activatedAt: now, activationCursor: opts.cursor ?? l.contextCursor ?? null, activationReason: reason }, now)!;
  }

  private patchBorrowed(chatId: string, patch: Partial<Lease>, now: string): Lease | null {
    const m = this.read();
    const l = m.get(chatId);
    if (!l || l.borrowedBy !== BORROWER) return null;
    const n = { ...l, ...patch };
    m.set(chatId, n);
    this.write(m, now);
    return n;
  }

  put(lease: Lease, now: string = new Date().toISOString()): void {
    const m = this.read();
    m.set(lease.chatId, { ...EMPTY_LEASE_FIELDS, ...lease, owner: OWNER });
    this.write(m, now);
  }
}

const EMPTY_LEASE_FIELDS = {
  contextWindow: null,
  contextCursor: null,
  activatedAt: null,
  activationCursor: null,
  activationReason: null,
  autoActivate: { onMention: false, onOwnPromptFinish: false },
};

/**
 * Is a timeline item actionable for this lease? Only if the chat is borrowed AND activated AND the
 * item is after the activation point. Everything else (incl. the borrow-time context window) is context.
 */
export function isActionable(lease: Lease | undefined, item: { epoch?: string; seq?: number; timestamp?: string }): boolean {
  if (!lease || lease.borrowedBy !== BORROWER || !lease.activatedAt) return false;
  const c = lease.activationCursor;
  if (c && typeof item.seq === "number") {
    // Treat a missing epoch on either side as the same epoch so stream items aren't
    // wrongly marked non-actionable when the activation cursor carried an epoch and the live event didn't (or vice versa).
    const sameEpoch = !c.epoch || !item.epoch || item.epoch === c.epoch;
    if (sameEpoch) return item.seq > c.seq;
    return true; // a new epoch is a history replacement after the activation point
  }
  if (item.timestamp) return item.timestamp > lease.activatedAt;
  return true;
}
