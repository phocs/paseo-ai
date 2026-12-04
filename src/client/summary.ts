import type { ChatEvent, Cursor } from "./events.ts";

/** First sentence of `text`, clipped to `max` characters (default 140). */
export function firstSentence(text: string, max = 140): string {
  const t = String(text ?? "").replace(/\s+/g, " ").trim();
  if (!t) return "";
  const m = t.match(/^.+?[.!?…](?=\s|$)/);
  let s = m ? m[0] : t;
  if (s.length > max) s = s.slice(0, Math.max(0, max - 1)).trimEnd() + "…";
  return s;
}

export function eventText(ev: ChatEvent): string {
  if (ev.kind === "timeline") return String(ev.item?.text ?? ev.item?.message ?? ev.item?.title ?? "");
  if (ev.kind === "turn") return ev.phase === "failed" ? String(ev.detail?.error ?? ev.phase) : ev.phase;
  if (ev.kind === "permission_requested") return String(ev.request?.title ?? ev.request?.name ?? ev.request?.kind ?? "permission requested");
  if (ev.kind === "error") return ev.error;
  if (ev.kind === "other") return ev.type;
  return ev.kind;
}

export function eventKind(ev: ChatEvent): string {
  if (ev.kind === "timeline") return ev.itemType || "timeline";
  if (ev.kind === "turn") return `turn:${ev.phase}`;
  return ev.kind;
}

export function eventCursor(ev: ChatEvent): Cursor | null {
  if (ev.kind === "timeline") return { epoch: ev.epoch, seq: ev.seq };
  if (ev.kind === "rewind") return { epoch: ev.epoch, seq: ev.seq };
  return null;
}

/** Compact one-line record for a summary file (agent, kind, ≤140-char first sentence, cursor). */
export interface EventSummary {
  at: string;
  agent: string;
  kind: string;
  summary: string;
  cursor: Cursor | null;
}

export function summarizeEvent(ev: ChatEvent, at = new Date().toISOString()): EventSummary {
  return {
    at,
    agent: ev.chatId,
    kind: eventKind(ev),
    summary: firstSentence(eventText(ev)),
    cursor: eventCursor(ev),
  };
}

export function formatSummaryLine(ev: ChatEvent, at?: string): string {
  return JSON.stringify(summarizeEvent(ev, at));
}
