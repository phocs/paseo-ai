/** Normalized, agent-friendly view of the SDK's per-chat timeline stream. */

export interface Cursor {
  epoch: string;
  seq: number;
}

export type ChatEvent = (
  | { kind: "timeline"; chatId: string; seq: number; epoch: string; itemType: string; item: any; turnId?: string; timestamp?: string; replayed?: boolean }
  | { kind: "turn"; chatId: string; phase: "started" | "completed" | "failed" | "canceled"; turnId?: string; timestamp?: string; detail?: any }
  | { kind: "permission_requested"; chatId: string; request: any; timestamp?: string }
  | { kind: "permission_resolved"; chatId: string; requestId: string; resolution: any; timestamp?: string }
  | { kind: "reset"; chatId: string; epoch: string } // history replaced: cursor re-baselined
  | { kind: "rewind"; chatId: string; epoch: string; seq: number; retireFromSeq: number }
  | { kind: "restored"; chatId: string } // socket reconnected; missed rows are replayed right after
  | { kind: "error"; chatId: string; error: string }
  | { kind: "other"; chatId: string; type: string; raw: any }
) & {
  /**
   * true only when the chat is borrowed AND activated AND the item is after the activation point.
   * Everything else is context: visible, never to be acted on or routed.
   */
  actionable?: boolean;
  /** Part of the bounded recent-context window returned by borrow(). */
  context?: boolean;
};

/** Map one SDK PaseoAgentTimelineEvent to zero or one ChatEvent. */
export function normalizeStreamEvent(raw: any): ChatEvent | null {
  const chatId = String(raw?.agentId ?? "");
  const ev = raw?.event ?? {};
  const type = String(ev.type ?? "unknown");
  const timestamp = typeof raw?.timestamp === "string" ? raw.timestamp : undefined;
  switch (type) {
    case "timeline":
      if (typeof raw.seq !== "number") return { kind: "other", chatId, type, raw };
      return { kind: "timeline", chatId, seq: raw.seq, epoch: String(raw.epoch ?? ""), itemType: String(ev.item?.type ?? "unknown"), item: ev.item, turnId: ev.turnId, timestamp };
    case "turn_started":
      return { kind: "turn", chatId, phase: "started", turnId: ev.turnId, timestamp };
    case "turn_completed":
      return { kind: "turn", chatId, phase: "completed", turnId: ev.turnId, timestamp, detail: { usage: ev.usage } };
    case "turn_failed":
      return { kind: "turn", chatId, phase: "failed", turnId: ev.turnId, timestamp, detail: { error: ev.error ?? ev.message } };
    case "turn_canceled":
      return { kind: "turn", chatId, phase: "canceled", turnId: ev.turnId, timestamp, detail: { reason: ev.reason } };
    case "permission_requested":
      return { kind: "permission_requested", chatId, request: ev.request, timestamp };
    case "permission_resolved":
      return { kind: "permission_resolved", chatId, requestId: String(ev.requestId), resolution: ev.resolution, timestamp };
    case "replacement":
      return { kind: "reset", chatId, epoch: String(ev.epoch) };
    case "rewind":
      return { kind: "rewind", chatId, epoch: String(ev.epoch), seq: Number(ev.seq), retireFromSeq: Number(ev.retireFromSeq) };
    case "subscription_restored":
      return { kind: "restored", chatId };
    case "error":
      return { kind: "error", chatId, error: String(ev.error ?? "unknown error") };
    default:
      return { kind: "other", chatId, type, raw };
  }
}

/** Convert a fetch_agent_timeline payload's entries into timeline ChatEvents (marked replayed). */
export function eventsFromTimelinePage(chatId: string, page: any): { events: ChatEvent[]; endCursor: Cursor | null; reset: boolean } {
  const epoch = String(page?.epoch ?? page?.endCursor?.epoch ?? "");
  const events: ChatEvent[] = [];
  for (const e of Array.isArray(page?.entries) ? page.entries : []) {
    const seq = Number(e?.seqEnd ?? e?.seq ?? NaN);
    if (!Number.isFinite(seq)) continue;
    events.push({ kind: "timeline", chatId, seq, epoch, itemType: String(e?.item?.type ?? "unknown"), item: e?.item, turnId: e?.turnId, timestamp: e?.timestamp, replayed: true });
  }
  let endCursor = page?.endCursor ? { epoch: String(page.endCursor.epoch), seq: Number(page.endCursor.seq) } : null;
  if (!endCursor && events.length) {
    const last = events[events.length - 1];
    if (last.kind === "timeline") endCursor = { epoch: last.epoch, seq: last.seq };
  }
  return { events, endCursor, reset: page?.reset === true || page?.staleCursor === true };
}

/** A resume cursor from a timeline page; never null (seq 0 if the chat is empty). */
export function cursorFromPage(page: { events: ChatEvent[]; endCursor: Cursor | null }, fallbackEpoch = ""): Cursor {
  if (page.endCursor && Number.isFinite(page.endCursor.seq)) return page.endCursor;
  for (let i = page.events.length - 1; i >= 0; i--) {
    const e = page.events[i];
    if (e.kind === "timeline") return { epoch: e.epoch, seq: e.seq };
  }
  return { epoch: fallbackEpoch, seq: 0 };
}

/** Timeline events strictly after `prev` (same epoch: seq >; new/missing epoch: keep). Non-timeline events pass through. */
export function eventsAfterCursor(events: ChatEvent[], prev: Cursor | null | undefined): ChatEvent[] {
  if (!prev) return events;
  return events.filter((e) => {
    if (e.kind !== "timeline") return true;
    const sameEpoch = !prev.epoch || !e.epoch || e.epoch === prev.epoch;
    return sameEpoch ? e.seq > prev.seq : true;
  });
}
