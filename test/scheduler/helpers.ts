import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { normalizeSnapshot, normalizeTimelinePayload, type PaseoApi } from "../../src/scheduler/api.ts";
import type { AddressingContext } from "../../src/scheduler/addressing.ts";
import type { Lease } from "../../src/core/leases.ts";

export const activeLease = (id: string, over: Partial<Lease> = {}): Lease => ({
  chatId: id, owner: "user", borrowedBy: "paseo-agent", borrowedAt: "1970-01-01T00:00:00.000Z", releasedAt: null, reason: "test", task: null, releaseCause: null,
  contextWindow: null, contextCursor: null, activatedAt: "1970-01-01T00:00:00.000Z", activationCursor: null, activationReason: "test",
  autoActivate: { onMention: false, onOwnPromptFinish: false }, ...over,
});
import type { ChatSnapshot, TimelineCursor, TimelinePage } from "../../src/scheduler/types.ts";

const here = dirname(fileURLToPath(import.meta.url));
export const fixture = (name: string): any => JSON.parse(readFileSync(join(here, "fixtures", name), "utf8"));

export const GA = "22222222-2222-4222-8222-222222222222"; // "Auditor" in the fixtures

/** Snapshots as the SDK would return them (fixtures are wrapped in the fetch_agents_response shape). */
export function fixtureChats(): { page1: ChatSnapshot[]; page2: ChatSnapshot[] } {
  return {
    page1: fixture("agents-page1.json").entries.map((e: any) => normalizeSnapshot(e.agent)),
    page2: fixture("agents-page2.json").entries.map((e: any) => normalizeSnapshot(e.agent)),
  };
}

/** Test ctx: every borrowed id gets an ACTIVATED lease unless `leases` is given explicitly. */
export const ctx = (over: Partial<AddressingContext> = {}): AddressingContext => ({
  borrowed: over.borrowed ?? new Set(),
  leases: over.leases ?? new Map([...(over.borrowed ?? [])].map((id) => [id, activeLease(id)])),
  mentionPatterns: [/paseo-agent/i, /\bagentbot\b/i, /\bstakeholder\b/i],
  ...over,
});

/** Scriptable in-memory PaseoApi. */
export class FakeApi implements PaseoApi {
  pages: { chats: ChatSnapshot[]; nextCursor: string | null }[] = [];
  listCalls = 0;
  failListAtCall: number | null = null;
  timelines = new Map<string, (cursor: TimelineCursor | null) => TimelinePage | Error>();
  timelineCalls: { id: string; cursor: TimelineCursor | null }[] = [];

  /** Each array is one server page; cursors are "p1", "p2", ... */
  setPages(...pages: ChatSnapshot[][]): void {
    this.pages = pages.map((chats, i) => ({ chats, nextCursor: i + 1 < pages.length ? `p${i + 1}` : null }));
  }

  async listChatsPage({ cursor }: { cursor: string | null }) {
    this.listCalls++;
    if (this.failListAtCall !== null && this.listCalls === this.failListAtCall) throw new Error("boom: network");
    const idx = cursor ? Number(cursor.slice(1)) : 0;
    return this.pages[idx];
  }

  async fetchTimeline(id: string, { cursor }: { cursor: TimelineCursor | null; limit: number }): Promise<TimelinePage> {
    this.timelineCalls.push({ id, cursor });
    const fn = this.timelines.get(id);
    if (!fn) return { epoch: "e", reset: false, staleCursor: false, gap: false, endCursor: cursor ?? { epoch: "e", seq: 0 }, rows: [] };
    const r = fn(cursor);
    if (r instanceof Error) throw r;
    return r;
  }

  listHandlers: Array<(u: any) => void> = [];
  timelineHandlers = new Map<string, Array<(e: any) => void>>();

  subscribeChatList(handler: (u: any) => void) {
    this.listHandlers.push(handler);
    return { ready: Promise.resolve(), unsubscribe: () => { this.listHandlers = this.listHandlers.filter((h) => h !== handler); } };
  }
  subscribeTimeline(chatId: string, handler: (e: any) => void) {
    const arr = this.timelineHandlers.get(chatId) ?? [];
    arr.push(handler);
    this.timelineHandlers.set(chatId, arr);
    return { ready: Promise.resolve(), unsubscribe: () => {
      const left = (this.timelineHandlers.get(chatId) ?? []).filter((h) => h !== handler);
      this.timelineHandlers.set(chatId, left);
    } };
  }
  emitTimeline(chatId: string, event: any) {
    for (const h of this.timelineHandlers.get(chatId) ?? []) h(event);
  }

  async close() {}

}

export const page = (rows: any[], endSeq: number, extra: Partial<TimelinePage> = {}): TimelinePage => ({
  epoch: "e", reset: false, staleCursor: false, gap: false, endCursor: { epoch: "e", seq: endSeq }, rows, ...extra,
});

export const row = (type: string, text: string, seqEnd: number, extra: any = {}) => ({ type, text, timestamp: "2026-12-04T01:00:00.000Z", seqEnd, ...extra });

export { normalizeTimelinePayload };
