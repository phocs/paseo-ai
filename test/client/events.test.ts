import { test } from "node:test";
import assert from "node:assert/strict";
import { cursorFromPage, eventsAfterCursor, eventsFromTimelinePage, type ChatEvent } from "../../src/client/events.ts";

const ev = (seq: number, epoch = "e"): ChatEvent => ({ kind: "timeline", chatId: "c", seq, epoch, itemType: "assistant_message", item: { text: String(seq) } });

test("cursorFromPage: prefers endCursor, else last event, else seq 0", () => {
  assert.deepEqual(cursorFromPage({ events: [], endCursor: null }), { epoch: "", seq: 0 });
  assert.deepEqual(cursorFromPage({ events: [ev(3), ev(4)], endCursor: { epoch: "e", seq: 4 } }), { epoch: "e", seq: 4 });
  assert.deepEqual(cursorFromPage({ events: [ev(3), ev(4)], endCursor: null }), { epoch: "e", seq: 4 });
});

test("eventsFromTimelinePage derives endCursor from the last entry when the daemon omits it", () => {
  const page = eventsFromTimelinePage("c", {
    epoch: "e",
    entries: [{ seqEnd: 8, item: { type: "user_message", text: "hi" } }, { seqEnd: 9, item: { type: "assistant_message", text: "pong" } }],
  });
  assert.equal(page.events.length, 2);
  assert.deepEqual(page.endCursor, { epoch: "e", seq: 9 });
});

test("eventsAfterCursor: delivers only items after the resume point, including blank-epoch stream items", () => {
  const evs = [ev(8), ev(9), ev(10, ""), ev(11)];
  const after = eventsAfterCursor(evs, { epoch: "e", seq: 9 });
  assert.deepEqual(after.map((e: any) => e.seq), [10, 11]);
  assert.deepEqual(eventsAfterCursor(evs, null).map((e: any) => e.seq), [8, 9, 10, 11]);
});
