import { test } from "node:test";
import assert from "node:assert/strict";
import { firstSentence, formatSummaryLine, summarizeEvent } from "../../src/client/summary.ts";
import type { ChatEvent } from "../../src/client/events.ts";

test("firstSentence: first sentence, clipped to 140 chars", () => {
  assert.equal(firstSentence("Hello world. More later."), "Hello world.");
  assert.equal(firstSentence("No punctuation here"), "No punctuation here");
  assert.equal(firstSentence(""), "");
  const long = "A".repeat(200) + ".";
  const clipped = firstSentence(long, 140);
  assert.equal(clipped.length, 140);
  assert.ok(clipped.endsWith("…"));
});

test("summarizeEvent: compact line has agent, kind, ≤140-char summary, cursor", () => {
  const ev: ChatEvent = {
    kind: "timeline",
    chatId: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
    seq: 42,
    epoch: "e1",
    itemType: "assistant_message",
    item: { text: "The scan is ready. Additional detail follows." },
    actionable: true,
  };
  const s = summarizeEvent(ev, "2026-12-03T18:00:00.000Z");
  assert.deepEqual(s, {
    at: "2026-12-03T18:00:00.000Z",
    agent: ev.chatId,
    kind: "assistant_message",
    summary: "The scan is ready.",
    cursor: { epoch: "e1", seq: 42 },
  });
  const line = formatSummaryLine(ev, s.at);
  assert.equal(JSON.parse(line).summary, "The scan is ready.");
});
