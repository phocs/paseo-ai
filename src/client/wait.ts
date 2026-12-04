/**
 * Block until the next actionable inbox event after a stored consumer cursor.
 * Uses fs.watch (not a sleep poll) so a new append is noticed in well under 2s.
 */
import { existsSync, mkdirSync, readFileSync, statSync, watch, writeFileSync, type FSWatcher } from "node:fs";
import { dirname } from "node:path";
import { eventKind, eventText } from "./summary.ts";
import type { ChatEvent, Cursor } from "./events.ts";

export interface ConsumerState {
  /** Byte offset into inbox.jsonl already consumed. */
  offset: number;
  cursors: Record<string, Cursor>;
}

export interface WaitHit {
  agentId: string;
  kind: string;
  time: string;
  text: string;
  cursor: Cursor | null;
  actionable: true;
}

export function loadConsumer(path: string, inboxPath: string): ConsumerState {
  try {
    const raw = JSON.parse(readFileSync(path, "utf8"));
    const offset = Number(raw.offset ?? 0);
    return { offset: Number.isFinite(offset) && offset >= 0 ? offset : 0, cursors: raw.cursors && typeof raw.cursors === "object" ? raw.cursors : {} };
  } catch {
    // First wait: start at current EOF so we only wake on *new* events.
    let offset = 0;
    try { if (existsSync(inboxPath)) offset = statSync(inboxPath).size; } catch { /* */ }
    return { offset, cursors: {} };
  }
}

export function saveConsumer(path: string, state: ConsumerState): void {
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, JSON.stringify(state, null, 2) + "\n");
}

function parseInboxLine(line: string): (ChatEvent & { at?: string; type?: string }) | null {
  try {
    const o = JSON.parse(line);
    if (!o || typeof o !== "object") return null;
    // Context rows and session-log rows are not actionable wakes.
    if (o.type === "context" || o.type === "session-log" || o.type === "activated") return null;
    const ev = (o.type === "event" ? o : o) as ChatEvent & { at?: string; type?: string };
    if (!ev.kind || !ev.chatId) return null;
    return ev;
  } catch {
    return null;
  }
}

function afterCursor(ev: ChatEvent, cursors: Record<string, Cursor>): boolean {
  if (ev.kind !== "timeline") return true;
  const c = cursors[ev.chatId];
  if (!c) return true;
  const sameEpoch = !c.epoch || !ev.epoch || ev.epoch === c.epoch;
  if (sameEpoch) return ev.seq > c.seq;
  return true;
}

export function compactWaitJson(hit: WaitHit, textLimit = 300): string {
  const text = hit.text.length > textLimit ? hit.text.slice(0, textLimit) : hit.text;
  return JSON.stringify({ agentId: hit.agentId, kind: hit.kind, time: hit.time, text });
}

export function considerLine(line: string, agentIds: Set<string>, cursors: Record<string, Cursor>): WaitHit | null {
  const ev = parseInboxLine(line);
  if (!ev) return null;
  if (!agentIds.has(ev.chatId)) return null;
  if (ev.actionable !== true) return null;
  if (!afterCursor(ev, cursors)) return null;
  return {
    agentId: ev.chatId,
    kind: eventKind(ev),
    time: ev.at ?? (ev as any).timestamp ?? new Date().toISOString(),
    text: eventText(ev),
    cursor: ev.kind === "timeline" ? { epoch: ev.epoch, seq: ev.seq } : null,
    actionable: true,
  };
}

/**
 * Watch `inboxPath` and resolve with the next actionable event for `agentIds`.
 * Returns null on timeout. Updates and persists the consumer cursor on a hit.
 */
export async function waitForActionable(opts: {
  inboxPath: string;
  agentIds: string[];
  timeoutMs: number;
  consumerPath: string;
  textLimit?: number;
}): Promise<WaitHit | null> {
  const agents = new Set(opts.agentIds);
  const state = loadConsumer(opts.consumerPath, opts.inboxPath);
  const dir = dirname(opts.inboxPath);

  const scan = (): WaitHit | null => {
    if (!existsSync(opts.inboxPath)) return null;
    const buf = readFileSync(opts.inboxPath);
    if (buf.length < state.offset) state.offset = 0; // truncated
    const chunk = buf.subarray(state.offset).toString("utf8");
    const lines = chunk.split("\n");
    // Keep a trailing partial line unconsumed.
    const complete = chunk.endsWith("\n") ? lines : lines.slice(0, -1);
    const leftover = chunk.endsWith("\n") ? 0 : Buffer.byteLength(lines[lines.length - 1] ?? "", "utf8");
    let consumed = 0;
    for (const line of complete) {
      consumed += Buffer.byteLength(line, "utf8") + 1; // include \n
      if (!line.trim()) continue;
      const hit = considerLine(line, agents, state.cursors);
      if (hit) {
        state.offset += consumed;
        if (hit.cursor) state.cursors[hit.agentId] = hit.cursor;
        saveConsumer(opts.consumerPath, state);
        return hit;
      }
    }
    state.offset = buf.length - leftover;
    return null;
  };

  const first = scan();
  if (first) return first;

  mkdirSync(dir, { recursive: true });
  return await new Promise<WaitHit | null>((resolve) => {
    let settled = false;
    let watcher: FSWatcher | null = null;
    let dirWatcher: FSWatcher | null = null;
    const finish = (hit: WaitHit | null) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      try { watcher?.close(); } catch { /* */ }
      try { dirWatcher?.close(); } catch { /* */ }
      resolve(hit);
    };
    const onChange = () => {
      try {
        const hit = scan();
        if (hit) finish(hit);
      } catch { /* keep watching */ }
    };
    const timer = setTimeout(() => {
      saveConsumer(opts.consumerPath, state);
      finish(null);
    }, Math.max(0, opts.timeoutMs));
    timer.unref?.();
    try { watcher = watch(opts.inboxPath, onChange); } catch { /* file may not exist yet */ }
    try { dirWatcher = watch(dir, onChange); } catch { /* */ }
    // Close the race between the first scan and the watch starting.
    onChange();
  });
}
