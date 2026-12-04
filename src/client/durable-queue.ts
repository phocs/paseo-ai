/**
 * Append-only durable event queue (JSONL) plus a drain cursor.
 * The socket reader must never write here directly: a single consumer pulls
 * from the in-memory EventQueue and calls append() one event at a time.
 *
 * When a ready event is appended, ready.signal is touched so waiters using
 * fs.watch wake immediately (no poll interval).
 */
import { existsSync, mkdirSync, openSync, readFileSync, writeSync, fsyncSync, closeSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { eventCursor, eventKind, eventText, firstSentence } from "./summary.ts";
import type { ChatEvent, Cursor } from "./events.ts";

export const DEFAULT_STATE_DIR = process.env.PASEO_STATE_DIR?.trim() || "/home/box/paseo-ai-state";

export interface QueuedEvent {
  id: number;
  receivedAt: string;
  receivedMs: number;
  chatId: string;
  kind: string;
  actionable: boolean;
  /** Ready to drain: agent/assistant message, finished turn, or attention/permission. */
  ready: boolean;
  summary: string;
  cursor: Cursor | null;
  eventTs?: string;
  dedupeKey: string;
  ingestLagMs?: number;
  payload: Record<string, unknown>;
}

export interface DrainCursor {
  lastId: number;
  drainedAt?: string;
}

export interface QueueStats {
  total: number;
  ready: number;
  pending: number;
  lastId: number;
  drainedThrough: number;
  file: string;
  byChat: Record<string, number>;
}

export function isReadyEvent(ev: Pick<ChatEvent, "kind" | "actionable"> & { itemType?: string; phase?: string }): boolean {
  const kind = ev.kind === "timeline" ? String((ev as any).itemType ?? "timeline") : ev.kind === "turn" ? `turn:${(ev as any).phase}` : ev.kind;
  // Ready queue is for things a parent agent should drain: agent/user messages, finished turns, attention.
  // Reasoning tokens and tool calls stay in the durable log but are not ready.
  return (
    kind === "assistant_message" ||
    kind === "agent_message" ||
    kind === "notification" ||
    kind === "user_message" ||
    kind === "turn:completed" ||
    kind === "turn:failed" ||
    kind === "permission_requested"
  );
}

export function dedupeKeyOf(ev: ChatEvent): string {
  if (ev.kind === "timeline") return `t:${ev.chatId}:${ev.epoch}:${ev.seq}`;
  if (ev.kind === "turn") return `turn:${ev.chatId}:${ev.phase}:${ev.turnId ?? ev.timestamp ?? ""}`;
  if (ev.kind === "permission_requested") return `perm:${ev.chatId}:${(ev as any).request?.id ?? ev.timestamp ?? ""}`;
  return `o:${ev.chatId}:${ev.kind}:${(ev as any).timestamp ?? ""}`;
}

export function queuedFromChatEvent(ev: ChatEvent, id: number, now = Date.now()): QueuedEvent {
  const eventTs = (ev as any).timestamp as string | undefined;
  const eventMs = eventTs ? Date.parse(eventTs) : NaN;
  const kind = eventKind(ev);
  const ready = isReadyEvent(ev);
  return {
    id,
    receivedAt: new Date(now).toISOString(),
    receivedMs: now,
    chatId: ev.chatId,
    kind,
    actionable: ev.actionable === true,
    ready,
    summary: firstSentence(eventText(ev), 140),
    cursor: eventCursor(ev),
    eventTs,
    dedupeKey: dedupeKeyOf(ev),
    ingestLagMs: Number.isFinite(eventMs) ? Math.max(0, now - eventMs) : undefined,
    payload: compactPayload(ev),
  };
}

function compactPayload(ev: ChatEvent): Record<string, unknown> {
  const text = eventText(ev);
  const out: Record<string, unknown> = { kind: ev.kind };
  if (ev.kind === "timeline") {
    out.itemType = ev.itemType;
    out.seq = ev.seq;
    out.epoch = ev.epoch;
    out.text = text.length > 2000 ? text.slice(0, 2000) : text;
  } else if (ev.kind === "turn") {
    out.phase = ev.phase;
    out.turnId = ev.turnId;
  } else if (ev.kind === "error") {
    out.error = ev.error;
  }
  if ((ev as any).timestamp) out.timestamp = (ev as any).timestamp;
  return out;
}

export class DurableQueue {
  readonly eventsPath: string;
  readonly cursorPath: string;
  private lastId = 0;
  private records: QueuedEvent[] = [];
  private seen = new Set<string>();

  readonly signalPath: string;
  private readonly dir: string;

  constructor(dir: string) {
    mkdirSync(dir, { recursive: true });
    this.dir = dir;
    this.eventsPath = join(dir, "events.jsonl");
    this.cursorPath = join(dir, "drain-cursor.json");
    this.signalPath = join(dir, "ready.signal");
    this.reload();
  }

  /** Re-read the JSONL from disk (e.g. after a process restart). */
  reload(): void {
    this.records = [];
    this.seen = new Set();
    this.lastId = 0;
    if (!existsSync(this.eventsPath)) return;
    const buf = readFileSync(this.eventsPath, "utf8");
    for (const line of buf.split("\n")) {
      if (!line.trim()) continue;
      try {
        const rec = JSON.parse(line) as QueuedEvent;
        if (!rec || typeof rec.id !== "number") continue;
        this.records.push(rec);
        if (rec.dedupeKey) this.seen.add(rec.dedupeKey);
        if (rec.id > this.lastId) this.lastId = rec.id;
      } catch { /* skip corrupt lines */ }
    }
  }

  get size(): number { return this.records.length; }

  lastCursorFor(chatId: string): Cursor | null {
    for (let i = this.records.length - 1; i >= 0; i--) {
      const r = this.records[i];
      if (r.chatId === chatId && r.cursor) return r.cursor;
    }
    return null;
  }

  /**
   * Append one event. Returns the stored record, or the existing one if this
   * dedupe key was already written (reconnect replay). Never throws on dupes.
   */
  append(ev: ChatEvent, now = Date.now()): { record: QueuedEvent; duplicate: boolean } {
    const key = dedupeKeyOf(ev);
    if (this.seen.has(key)) {
      const existing = this.records.find((r) => r.dedupeKey === key)!;
      return { record: existing, duplicate: true };
    }
    const rec = queuedFromChatEvent(ev, this.lastId + 1, now);
    this.lastId = rec.id;
    this.seen.add(key);
    this.records.push(rec);
    this.writeLine(JSON.stringify(rec) + "\n");
    // Event-driven wake for waiters: touch after the JSONL line is durable.
    if (rec.ready) this.signalReady(rec);
    return { record: rec, duplicate: false };
  }

  /** Touch ready.signal so fs.watch waiters wake without polling. */
  private signalReady(rec: QueuedEvent): void {
    mkdirSync(this.dir, { recursive: true });
    writeFileSync(this.signalPath, JSON.stringify({ id: rec.id, at: rec.receivedAt, chatId: rec.chatId }) + "\n");
  }

  private writeLine(line: string): void {
    mkdirSync(dirname(this.eventsPath), { recursive: true });
    const fd = openSync(this.eventsPath, "a");
    try {
      writeSync(fd, line);
      fsyncSync(fd);
    } finally {
      closeSync(fd);
    }
  }

  drainCursor(): DrainCursor {
    try {
      const raw = JSON.parse(readFileSync(this.cursorPath, "utf8"));
      const lastId = Number(raw.lastId ?? 0);
      return { lastId: Number.isFinite(lastId) && lastId >= 0 ? lastId : 0, drainedAt: raw.drainedAt };
    } catch {
      return { lastId: 0 };
    }
  }

  private saveCursor(c: DrainCursor): void {
    mkdirSync(dirname(this.cursorPath), { recursive: true });
    writeFileSync(this.cursorPath, JSON.stringify(c, null, 2) + "\n");
  }

  peek(opts: { since?: number; chatId?: string; readyOnly?: boolean } = {}): QueuedEvent[] {
    const since = opts.since ?? this.drainCursor().lastId;
    return this.records.filter((r) => {
      if (r.id <= since) return false;
      if (opts.chatId && r.chatId !== opts.chatId) return false;
      if (opts.readyOnly !== false && !r.ready) return false;
      return true;
    });
  }

  /** Print-side: return pending ready events and advance the drain cursor past them. */
  drain(opts: { since?: number; chatId?: string } = {}): QueuedEvent[] {
    const pending = this.peek({ ...opts, readyOnly: true });
    if (!pending.length) return [];
    const lastId = Math.max(this.drainCursor().lastId, pending[pending.length - 1]!.id);
    // If filtering by chat, do not skip other chats' ids: only advance to the
    // max pending id among this result, but never past an earlier undrained
    // ready event of another chat.
    if (opts.chatId) {
      const others = this.records.filter((r) => r.ready && r.chatId !== opts.chatId && r.id > this.drainCursor().lastId && r.id < lastId);
      if (others.length) {
        const cap = others[0]!.id - 1;
        const kept = pending.filter((r) => r.id <= cap);
        if (kept.length) this.saveCursor({ lastId: kept[kept.length - 1]!.id, drainedAt: new Date().toISOString() });
        return kept;
      }
    }
    this.saveCursor({ lastId, drainedAt: new Date().toISOString() });
    return pending;
  }

  stats(): QueueStats {
    const drainedThrough = this.drainCursor().lastId;
    const byChat: Record<string, number> = {};
    let ready = 0;
    let pending = 0;
    for (const r of this.records) {
      byChat[r.chatId] = (byChat[r.chatId] ?? 0) + 1;
      if (r.ready) {
        ready += 1;
        if (r.id > drainedThrough) pending += 1;
      }
    }
    return { total: this.records.length, ready, pending, lastId: this.lastId, drainedThrough, file: this.eventsPath, byChat };
  }
}

export interface MonitorChatConfig {
  id: string;
  reason?: string;
  serverId?: string;
}

export interface DaemonConfig {
  chats: MonitorChatConfig[];
}

export function loadDaemonConfig(path: string): DaemonConfig {
  const raw = JSON.parse(readFileSync(path, "utf8"));
  const chats = Array.isArray(raw?.chats) ? raw.chats : [];
  return {
    chats: chats
      .map((c: any) => ({ id: String(c.id ?? c.chatId ?? "").trim(), reason: c.reason ? String(c.reason) : undefined, serverId: c.serverId ? String(c.serverId) : undefined }))
      .filter((c: MonitorChatConfig) => c.id.length > 0),
  };
}
