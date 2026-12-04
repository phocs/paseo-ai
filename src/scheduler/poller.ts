import { FatalApiError, type PaseoApi } from "./api.ts";
import { eventsFromRows, eventsFromSnapshot, isBorrowed, lastAssistantText, type AddressingContext } from "./addressing.ts";
import type { Registry } from "./registry.ts";
import type { ChatSnapshot, SchedulerEvent } from "./types.ts";

export interface PollOptions {
  timelinePageLimit: number;
  maxPagesPerChat?: number; // catch-up bound per tick
}

export interface PollResult {
  events: SchedulerEvent[];
  errors: { chatId: string; message: string }[];
  timelineFetches: number;
}

const NOT_FOUND = /not found|no such agent|unknown agent|does not exist/i;

/**
 * Catch-up pass over BORROWED chats in the registry (used at session open and after a reconnect).
 *  - Tier 0 (free): snapshot diff from the directory listing -> permissions / finished / error.
 *  - Tier 1 (1 call): timeline rows after the stored cursor, only if chat.updatedAt moved since the last
 *    poll. Rows are filtered by addressing rules; the rest of the transcript is dropped immediately.
 * New chats are baselined (cursor = current tail) so history is never replayed.
 */
export async function pollOnce(
  api: PaseoApi,
  registry: Registry,
  snapshots: ChatSnapshot[],
  ctx: AddressingContext,
  opts: PollOptions,
): Promise<PollResult> {
  const result: PollResult = { events: [], errors: [], timelineFetches: 0 };
  const byId = new Map(snapshots.map((s) => [s.id, s]));
  const maxPages = opts.maxPagesPerChat ?? 5;

  for (const entry of registry.list()) {
    const snap = byId.get(entry.id);
    if (!snap) continue; // absent this round (grace period); nothing to poll
    // Not borrowed => the user's chat in the user's pool: list metadata only, never a timeline fetch.
    if (!isBorrowed(snap, ctx)) continue;
    const firstSight = entry.cursor === null;
    let rowsSeen: Awaited<ReturnType<PaseoApi["fetchTimeline"]>>["rows"] = [];
    try {
      if (firstSight || snap.updatedAt !== entry.polledUpdatedAt) {
        for (let page = 0; page < maxPages; page++) {
          const res = await api.fetchTimeline(entry.id, { cursor: entry.cursor, limit: opts.timelinePageLimit });
          result.timelineFetches++;
          const rebaseline = entry.cursor === null || res.reset || res.staleCursor;
          if (!rebaseline) {
            rowsSeen = rowsSeen.concat(res.rows);
            result.events.push(...eventsFromRows(res.rows, snap, ctx));
          }
          if (res.endCursor) entry.cursor = res.endCursor;
          // keep paging only while we got a full page of new rows
          if (rebaseline || res.rows.length < opts.timelinePageLimit || !res.endCursor) break;
        }
        entry.polledUpdatedAt = snap.updatedAt;
      }
    } catch (err: any) {
      if (err instanceof FatalApiError) throw err;
      const message = String(err?.message ?? err);
      if (NOT_FOUND.test(message)) {
        registry.remove(entry.id, "destroyed");
        continue;
      }
      result.errors.push({ chatId: entry.id, message });
      continue; // cursor untouched: the same rows are retried next tick
    }
    result.events.push(...eventsFromSnapshot(snap, entry, ctx, { firstSight, lastAssistantText: lastAssistantText(rowsSeen) }));
  }
  registry.save();
  return result;
}
