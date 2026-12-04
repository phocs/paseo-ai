import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdirSync, writeFileSync, appendFileSync, existsSync } from "node:fs";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { mkdtempSync } from "node:fs";
import { compactWaitJson, considerLine, loadConsumer, waitForActionable } from "../../src/client/wait.ts";

const agent = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee";
const actionable = (text: string, seq: number, extra: Record<string, unknown> = {}) =>
  JSON.stringify({ type: "event", kind: "timeline", chatId: agent, seq, epoch: "e", itemType: "assistant_message", item: { text }, actionable: true, at: "2026-12-03T19:00:00.000Z", ...extra }) + "\n";

test("considerLine: only actionable events for the requested agent, after the cursor", () => {
  const ids = new Set([agent]);
  assert.equal(considerLine(actionable("hi", 5), ids, { [agent]: { epoch: "e", seq: 5 } }), null, "at cursor: skipped");
  const hit = considerLine(actionable("The scan is ready. More.", 6), ids, { [agent]: { epoch: "e", seq: 5 } });
  assert.ok(hit);
  assert.equal(hit.agentId, agent);
  assert.equal(hit.kind, "assistant_message");
  assert.equal(hit.text, "The scan is ready. More.");
  const ctx = JSON.stringify({ type: "context", kind: "timeline", chatId: agent, seq: 9, epoch: "e", itemType: "assistant_message", item: { text: "old" }, actionable: false }) + "\n";
  assert.equal(considerLine(ctx, ids, {}), null);
  const other = actionable("nope", 7).replace(agent, "00000000-0000-4000-8000-000000000000");
  assert.equal(considerLine(other, ids, {}), null);
  const compact = compactWaitJson(hit!, 300);
  const parsed = JSON.parse(compact);
  assert.deepEqual(Object.keys(parsed).sort(), ["agentId", "kind", "text", "time"]);
});

test("waitForActionable: fs.watch wakes on a new inbox append in under 2s; timeout exits as null", async () => {
  const dir = mkdtempSync(join(tmpdir(), "paseo-wait-"));
  const inbox = join(dir, "inbox.jsonl");
  const consumer = join(dir, "consumers", "default.json");
  writeFileSync(inbox, actionable("already seen if no cursor file... but first wait starts at EOF", 1));
  // First consumer: starts at EOF, so the existing line is not delivered.
  const pending = waitForActionable({ inboxPath: inbox, agentIds: [agent], timeoutMs: 2000, consumerPath: consumer });
  const t0 = Date.now();
  await new Promise((r) => setTimeout(r, 50));
  appendFileSync(inbox, actionable("pong", 2));
  const hit = await pending;
  const dt = Date.now() - t0;
  assert.ok(hit, "should have woken");
  assert.equal(hit!.text, "pong");
  assert.ok(dt < 2000, `latency ${dt}ms should be under 2s`);
  assert.ok(existsSync(consumer));
  // A second wait should not re-deliver seq 2.
  const timed = await waitForActionable({ inboxPath: inbox, agentIds: [agent], timeoutMs: 150, consumerPath: consumer });
  assert.equal(timed, null);
  const st = loadConsumer(consumer, inbox);
  assert.equal(st.cursors[agent]?.seq, 2);
});

test("waitForActionable: non-actionable appends do not wake; actionable does", async () => {
  const dir = mkdtempSync(join(tmpdir(), "paseo-wait-"));
  const inbox = join(dir, "inbox.jsonl");
  const consumer = join(dir, "consumers", "c.json");
  writeFileSync(inbox, "");
  const pending = waitForActionable({ inboxPath: inbox, agentIds: [agent], timeoutMs: 2000, consumerPath: consumer });
  await new Promise((r) => setTimeout(r, 30));
  appendFileSync(inbox, JSON.stringify({ type: "event", kind: "timeline", chatId: agent, seq: 3, epoch: "e", itemType: "assistant_message", item: { text: "context only" }, actionable: false }) + "\n");
  await new Promise((r) => setTimeout(r, 80));
  appendFileSync(inbox, actionable("now you may wake", 4));
  const hit = await pending;
  assert.ok(hit);
  assert.equal(hit!.text, "now you may wake");
});
