import type { ChatEntry } from "./registry.ts";
import { isActionable, type Lease } from "../core/leases.ts";
import type { ChatSnapshot, SchedulerEvent, TimelineRow } from "./types.ts";

export interface AddressingContext {
  /** Chat ids currently borrowed by paseo-agent (lease book). All chats are the user's. */
  borrowed: Set<string>;
  /** Lease book snapshot: activation state decides what is actionable (routed). */
  leases: Map<string, Lease>;
  mentionPatterns: RegExp[];
}

/** Only "borrowed" chats are ever read or acted on. Everything else is the user's, untouched. */
export type Relation = "borrowed" | null;

/** True only while paseo-agent holds a lease on the chat (exact id). */
export function isBorrowed(chat: { id: string }, ctx: AddressingContext): boolean {
  return ctx.borrowed.has(chat.id);
}

export function relationOf(chat: { id: string }, ctx: AddressingContext): Relation {
  return isBorrowed(chat, ctx) ? "borrowed" : null;
}

export function mentionsMe(text: string, ctx: AddressingContext): boolean {
  return text.length > 0 && ctx.mentionPatterns.some((re) => re.test(text));
}

const clip = (s: string, n = 600): string => (s.length > n ? `${s.slice(0, n)}…` : s);

/**
 * Events derived from the directory snapshot (cheap, no timeline fetch):
 * pending permissions, and attention transitions (finished / error / permission).
 * Mutates the registry entry's dedupe fields.
 */
export function eventsFromSnapshot(
  snap: ChatSnapshot,
  entry: ChatEntry,
  ctx: AddressingContext,
  opts: { firstSight: boolean; lastAssistantText?: string },
): SchedulerEvent[] {
  const rel = relationOf(snap, ctx);
  const out: SchedulerEvent[] = [];
  const base = { chatId: snap.id, chatTitle: snap.title };

  // 1) pending permission / question requests: only on borrowed chats (the user answers their own).
  const known = new Set(entry.seenPermissionIds);
  for (const p of snap.pendingPermissions) {
    if (known.has(p.id)) continue;
    const text = [p.title, p.description, p.name].filter(Boolean).join(" — ");
    if (rel !== null && isActionable(ctx.leases.get(snap.id), { timestamp: snap.updatedAt })) {
      out.push({
        ...base,
        id: `${snap.id}:permission:${p.id}`,
        kind: "permission",
        ts: snap.updatedAt,
        text: clip(`[${p.kind ?? "request"}] ${text || "approval needed"}`),
        reason: rel,
      });
    }
  }
  entry.seenPermissionIds = snap.pendingPermissions.map((p) => p.id);

  // 2) attention transitions
  const ts = snap.attentionTimestamp;
  if (ts && ts !== entry.seenAttentionTs) {
    // On first sight the timestamp is history, not news: record it without emitting.
    if (!opts.firstSight && rel !== null && isActionable(ctx.leases.get(snap.id), { timestamp: ts })) {
      if (snap.attentionReason === "error") {
        out.push({ ...base, id: `${snap.id}:error:${ts}`, kind: "error", ts, text: clip(snap.lastError ?? "agent reported an error"), reason: rel });
      } else if (snap.attentionReason === "finished") {
        const tail = opts.lastAssistantText ? ` — ${opts.lastAssistantText}` : "";
        out.push({ ...base, id: `${snap.id}:finished:${ts}`, kind: "finished", ts, text: clip(`turn finished${tail}`), reason: rel });
      } else if (snap.attentionReason === "permission" && snap.pendingPermissions.length === 0) {
        out.push({ ...base, id: `${snap.id}:permission:attn-${ts}`, kind: "permission", ts, text: "agent needs permission", reason: rel });
      }
    }
    entry.seenAttentionTs = ts;
  }
  return out;
}

/** Events derived from NEW timeline rows only. Everything not addressed to me is dropped here. */
export function eventsFromRows(
  rows: TimelineRow[],
  chat: { id: string; title: string | null; parentId?: string | null },
  ctx: AddressingContext,
): SchedulerEvent[] {
  const rel = relationOf(chat, ctx);
  const out: SchedulerEvent[] = [];
  if (rel === null) return out; // not borrowed: the user's chat, never read
  const lease = ctx.leases.get(chat.id);
  for (const r of rows) {
    const base = { chatId: chat.id, chatTitle: chat.title, ts: r.timestamp };
    if (!isActionable(lease, { seq: r.seqEnd, timestamp: r.timestamp })) {
      // Borrowed but not activated (or before the activation point): context only, never routed —
      // unless the agent opted into auto-activation on a mention.
      const mention = (r.type === "assistant_message" || r.type === "notification") && mentionsMe(r.text, ctx);
      if (mention && lease?.autoActivate?.onMention && !(lease.activatedAt && lease.borrowedAt && r.timestamp && r.timestamp <= lease.borrowedAt)) {
        if (lease.contextCursor && r.seqEnd <= lease.contextCursor.seq) continue; // borrow-time context: never actionable
        out.push({ ...base, id: `${chat.id}:mention:${r.seqEnd}`, kind: "mention", text: clip(r.text), reason: "auto-activated:mention", activateAtSeq: r.seqEnd - 1 });
      }
      continue;
    }
    if (r.type === "assistant_message" || r.type === "notification") {
      if (mentionsMe(r.text, ctx)) {
        out.push({ ...base, id: `${chat.id}:mention:${r.seqEnd}`, kind: "mention", text: clip(r.text), reason: "mention" });
      } else if (r.type === "notification" && rel !== null && (r.level === "error" || r.level === "warning")) {
        out.push({ ...base, id: `${chat.id}:error:n${r.seqEnd}`, kind: "error", text: clip(r.text), reason: rel });
      }
    } else if (r.type === "error") {
      if (rel !== null || mentionsMe(r.text, ctx)) {
        out.push({ ...base, id: `${chat.id}:error:r${r.seqEnd}`, kind: "error", text: clip(r.text), reason: rel ?? "mention" });
      }
    }
    // user_message / reasoning / tool_call / todo / compaction ...: not addressed to me -> ignored.
  }
  return out;
}

export function lastAssistantText(rows: TimelineRow[]): string | undefined {
  for (let i = rows.length - 1; i >= 0; i--) if (rows[i].type === "assistant_message" && rows[i].text) return clip(rows[i].text, 300);
  return undefined;
}
