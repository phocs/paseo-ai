import { mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { dirname } from "node:path";
import type { ChatSnapshot, TimelineCursor } from "./types.ts";
import { BORROWER, OWNER, type Borrower, type Lease } from "./leases.ts";

export interface ChatEntry {
  id: string;
  /** Every chat is the user's. paseo-agent only ever borrows. */
  owner: typeof OWNER;
  /** Lease mirror (source of truth: LeaseBook / state/leases.json). */
  borrowedBy: Borrower | null;
  borrowedAt: string | null;
  releasedAt: string | null;
  contextWindow: number | null; // recent items fetched at borrow as context only
  activatedAt: string | null; // null = borrowed but not activated: nothing is routed
  activationCursor: { epoch: string; seq: number } | null;
  reason: string | null; // why it was (last) borrowed
  task: string | null;
  title: string | null;
  status: string;
  parentId: string | null;
  labels: Record<string, string>;
  updatedAt: string;
  firstSeenAt: string;
  lastSeenAt: string;
  misses: number; // consecutive full discoveries in which this chat was absent
  /** Last timeline position already examined. null = not baselined yet. */
  cursor: TimelineCursor | null;
  /** chat.updatedAt value at the time we last polled its timeline (poll gating). */
  polledUpdatedAt: string | null;
  /** attentionTimestamp already turned into an event (dedupe for snapshot-derived events). */
  seenAttentionTs: string | null;
  /** pending permission ids already reported. */
  seenPermissionIds: string[];
}

export interface RemovedChat {
  id: string;
  title: string | null;
  reason: "archived" | "destroyed" | "manual";
  removedAt: string;
}

export interface ReconcileDiff {
  added: ChatEntry[];
  removed: RemovedChat[];
  updated: string[]; // ids whose title/status/updatedAt changed
}

interface PersistedState {
  version: 2;
  savedAt: string;
  chats: Record<string, ChatEntry>;
  recentlyRemoved: RemovedChat[];
}

const MAX_REMOVED_HISTORY = 200;

/**
 * Live map of chatId -> ChatEntry. Chats are ephemeral: reconcile() adds new ones and removes
 * ones that were archived or vanished. Persisted atomically so a restart resumes cursors.
 */
export class Registry {
  readonly chats = new Map<string, ChatEntry>();
  recentlyRemoved: RemovedChat[] = [];
  readonly path: string | null;
  readonly removeAfterMisses: number;

  constructor(opts: { path?: string | null; removeAfterMisses?: number } = {}) {
    this.path = opts.path ?? null;
    this.removeAfterMisses = Math.max(1, opts.removeAfterMisses ?? 2);
  }

  static load(path: string, opts: { removeAfterMisses?: number } = {}): Registry {
    const reg = new Registry({ path, ...opts });
    let text: string;
    try {
      text = readFileSync(path, "utf8");
    } catch {
      return reg; // first run
    }
    try {
      const s = JSON.parse(text) as { version: number; chats?: Record<string, any>; recentlyRemoved?: RemovedChat[] };
      if ((s.version === 1 || s.version === 2) && s.chats) {
        // v1 had no lease fields: every chat becomes the user's, not borrowed.
        for (const [id, e] of Object.entries(s.chats)) reg.chats.set(id, withLeaseDefaults(e));
        reg.recentlyRemoved = s.recentlyRemoved ?? [];
      }
    } catch {
      // Corrupt file: keep it for forensics, start clean (chats get re-baselined, nothing replays).
      try { renameSync(path, `${path}.corrupt-${Date.now()}`); } catch { /* ignore */ }
    }
    return reg;
  }

  save(now: string = new Date().toISOString()): void {
    if (!this.path) return;
    const state: PersistedState = {
      version: 2,
      savedAt: now,
      chats: Object.fromEntries(this.chats),
      recentlyRemoved: this.recentlyRemoved.slice(-MAX_REMOVED_HISTORY),
    };
    mkdirSync(dirname(this.path), { recursive: true });
    const tmp = `${this.path}.tmp-${process.pid}`;
    writeFileSync(tmp, JSON.stringify(state, null, 2), { mode: 0o600 });
    renameSync(tmp, this.path); // atomic on the same filesystem
  }

  get(id: string): ChatEntry | undefined {
    return this.chats.get(id);
  }

  list(): ChatEntry[] {
    return [...this.chats.values()];
  }

  /**
   * Apply a COMPLETE listing of active (non-archived) chats. Callers must not call this with a
   * partial/failed listing: absence from `snapshots` is treated as evidence the chat is gone.
   */
  reconcile(snapshots: ChatSnapshot[], now: string = new Date().toISOString()): ReconcileDiff {
    const diff: ReconcileDiff = { added: [], removed: [], updated: [] };
    const seen = new Set<string>();

    for (const snap of snapshots) {
      if (snap.archivedAt) {
        const existing = this.chats.get(snap.id);
        if (existing) diff.removed.push(this.drop(existing, "archived", now));
        continue; // never register an archived chat
      }
      seen.add(snap.id);
      const existing = this.chats.get(snap.id);
      if (!existing) {
        const entry: ChatEntry = {
          id: snap.id,
          owner: OWNER,
          borrowedBy: null,
          borrowedAt: null,
          contextWindow: null,
          activatedAt: null,
          activationCursor: null,
          releasedAt: null,
          reason: null,
          task: null,
          title: snap.title,
          status: String(snap.status),
          parentId: snap.parentId,
          labels: snap.labels,
          updatedAt: snap.updatedAt,
          firstSeenAt: now,
          lastSeenAt: now,
          misses: 0,
          cursor: null,
          polledUpdatedAt: null,
          seenAttentionTs: null,
          seenPermissionIds: [],
        };
        this.chats.set(snap.id, entry);
        diff.added.push(entry);
      } else {
        if (existing.title !== snap.title || existing.status !== String(snap.status) || existing.updatedAt !== snap.updatedAt) {
          diff.updated.push(snap.id);
        }
        existing.title = snap.title;
        existing.status = String(snap.status);
        existing.parentId = snap.parentId;
        existing.labels = snap.labels;
        existing.updatedAt = snap.updatedAt;
        existing.lastSeenAt = now;
        existing.misses = 0;
      }
    }

    for (const entry of [...this.chats.values()]) {
      if (seen.has(entry.id)) continue;
      // Absent but not reported archived (archived chats are filtered out server-side).
      // Archived and deleted chats look identical here, so label by absence.
      if (diff.removed.some((r) => r.id === entry.id)) continue;
      entry.misses += 1;
      if (entry.misses >= this.removeAfterMisses) diff.removed.push(this.drop(entry, "destroyed", now));
    }
    return diff;
  }

  /** Resolve a full or short (prefix) chat id against known chats. Ambiguous/unknown -> null. */
  resolveId(idOrPrefix: string): string | null {
    if (this.chats.has(idOrPrefix)) return idOrPrefix;
    const hits = [...this.chats.keys()].filter((k) => k.startsWith(idOrPrefix));
    return hits.length === 1 ? hits[0] : null;
  }

  /** Mirror the lease book onto entries (owner stays "user"; lease fields follow the book). */
  applyLeases(leases: Map<string, Lease>): void {
    for (const e of this.chats.values()) {
      const l = leases.get(e.id);
      e.owner = OWNER;
      e.borrowedBy = l?.borrowedBy === BORROWER ? BORROWER : null;
      e.borrowedAt = l?.borrowedAt ?? null;
      const freshBorrow = l?.borrowedBy === BORROWER && e.borrowedAt !== (l?.borrowedAt ?? null);
      if (freshBorrow) {
        // New lease: re-baseline at the current tail so prior history is never processed as actionable.
        e.cursor = null;
        e.polledUpdatedAt = null;
      }
      e.contextWindow = l?.contextWindow ?? null;
      e.activatedAt = l?.activatedAt ?? null;
      e.activationCursor = l?.activationCursor ?? null;
      e.releasedAt = l?.releasedAt ?? null;
      e.reason = l?.reason ?? null;
      e.task = l?.task ?? null;
    }
  }

  borrowed(): ChatEntry[] {
    return this.list().filter((e) => e.borrowedBy === BORROWER);
  }

  /** Explicit removal (e.g. timeline fetch says the agent does not exist). */
  remove(id: string, reason: RemovedChat["reason"] = "manual", now: string = new Date().toISOString()): RemovedChat | null {
    const e = this.chats.get(id);
    return e ? this.drop(e, reason, now) : null;
  }

  private drop(entry: ChatEntry, reason: RemovedChat["reason"], now: string): RemovedChat {
    this.chats.delete(entry.id);
    const r: RemovedChat = { id: entry.id, title: entry.title, reason, removedAt: now };
    this.recentlyRemoved.push(r);
    return r;
  }
}

export function withLeaseDefaults(e: any): ChatEntry {
  return {
    ...e,
    owner: OWNER,
    borrowedBy: e.borrowedBy === BORROWER ? BORROWER : null,
    borrowedAt: e.borrowedAt ?? null,
    contextWindow: e.contextWindow ?? null,
    activatedAt: e.activatedAt ?? null,
    activationCursor: e.activationCursor ?? null,
    releasedAt: e.releasedAt ?? null,
    reason: e.reason ?? null,
    task: e.task ?? null,
  };
}
