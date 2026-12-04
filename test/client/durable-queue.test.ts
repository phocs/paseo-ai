import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { EventQueue } from "../../src/client/queue.ts";
import { DurableQueue, isReadyEvent, queuedFromChatEvent } from "../../src/client/durable-queue.ts";
import type { ChatEvent } from "../../src/client/events.ts";

const dir = () => mkdtempSync(join(tmpdir(), "dq-"));
const assistant = (chatId: string, seq: number, text: string, extra: Partial<ChatEvent> = {}): ChatEvent => ({
  kind: "timeline", chatId, seq, epoch: "e", itemType: "assistant_message", item: { text },
  timestamp: "2026-12-03T19:00:00.000Z", actionable: true, ...extra,
});
const user = (chatId: string, seq: number, text: string): ChatEvent => ({
  kind: "timeline", chatId, seq, epoch: "e", itemType: "user_message", item: { text },
  timestamp: "2026-12-03T19:00:00.000Z", actionable: true,
});
const tool = (chatId: string, seq: number): ChatEvent => ({
  kind: "timeline", chatId, seq, epoch: "e", itemType: "tool_call", item: {}, actionable: false,
});

test("durability: events survive a restart (new DurableQueue on the same file)", () => {
  const d = dir();
  const a = new DurableQueue(d);
  a.append(assistant("chat-a", 1, "Hello from the agent."));
  a.append(assistant("chat-a", 2, "Second line."));
  assert.equal(a.size, 2);
  const b = new DurableQueue(d);
  assert.equal(b.size, 2);
  assert.equal(b.peek()[0]!.summary, "Hello from the agent.");
  assert.equal(b.peek()[1]!.kind, "assistant_message");
  assert.ok(b.peek()[0]!.ready);
  rmSync(d, { recursive: true, force: true });
});

test("reconnect replay is deduped: the same cursor is stored once, later seq is kept", () => {
  const d = dir();
  const q = new DurableQueue(d);
  const first = q.append(assistant("c", 10, "pong"));
  const again = q.append(assistant("c", 10, "pong"));
  const next = q.append(assistant("c", 11, "again"));
  assert.equal(first.duplicate, false);
  assert.equal(again.duplicate, true);
  assert.equal(again.record.id, first.record.id);
  assert.equal(next.duplicate, false);
  assert.equal(q.size, 2);
  const reloaded = new DurableQueue(d);
  assert.equal(reloaded.append(assistant("c", 10, "pong")).duplicate, true);
  assert.equal(reloaded.size, 2);
  rmSync(d, { recursive: true, force: true });
});

test("drain cursor: peek does not advance; drain prints pending ready events and advances; since/chat filters work", () => {
  const d = dir();
  const q = new DurableQueue(d);
  const a = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
  const b = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
  q.append(tool(a, 1));
  q.append(assistant(a, 2, "one"));
  q.append(assistant(b, 2, "other chat"));
  q.append(assistant(a, 3, "two"));
  assert.equal(q.peek().length, 3, "tool_call is not ready, three assistant messages are");
  assert.equal(q.drainCursor().lastId, 0);
  const peeked = q.peek();
  assert.equal(q.drainCursor().lastId, 0, "peek does not advance");
  const first = q.drain();
  assert.deepEqual(first.map((e) => e.summary), ["one", "other chat", "two"]);
  assert.equal(q.drainCursor().lastId, first[first.length - 1]!.id);
  assert.equal(q.drain().length, 0, "second drain is empty");
  assert.equal(q.peek().length, 0);

  const q2 = new DurableQueue(d);
  q2.append(assistant(a, 4, "after restart"));
  assert.equal(q2.drainCursor().lastId, first[first.length - 1]!.id, "cursor survives restart");
  const onlyA = q2.peek({ chatId: a });
  assert.equal(onlyA.length, 1);
  assert.equal(onlyA[0]!.summary, "after restart");
  const drainedA = q2.drain({ chatId: a });
  assert.equal(drainedA.length, 1);
  assert.equal(q2.drain().length, 0);
  rmSync(d, { recursive: true, force: true });
});

test("drain --since starts after the given id", () => {
  const d = dir();
  const q = new DurableQueue(d);
  q.append(assistant("c", 1, "a"));
  q.append(assistant("c", 2, "b"));
  q.append(assistant("c", 3, "c"));
  const mid = q.peek()[1]!.id;
  const rest = q.drain({ since: mid });
  assert.deepEqual(rest.map((e) => e.summary), ["c"]);
  assert.ok(q.drainCursor().lastId >= rest[0]!.id);
  rmSync(d, { recursive: true, force: true });
});

test("non-blocking consumer under a burst: the producer never waits, consumer pulls one at a time into the durable queue", async () => {
  const d = dir();
  const durable = new DurableQueue(d);
  const mem = new EventQueue<ChatEvent>(10_000);
  const chat = "c";
  const n = 200;
  // Burst: producer pushes without awaiting the consumer.
  for (let i = 1; i <= n; i++) mem.push(assistant(chat, i, `msg ${i}`));
  assert.equal(mem.size, n);
  let processed = 0;
  while (mem.size) {
    const ev = mem.tryPull();
    assert.ok(ev);
    durable.append(ev!);
    processed += 1;
  }
  assert.equal(processed, n);
  assert.equal(durable.size, n);
  assert.equal(durable.stats().pending, n);
  assert.equal(durable.lastCursorFor(chat)?.seq, n);
  rmSync(d, { recursive: true, force: true });
});

test("isReadyEvent: assistant/turn-finished/attention are ready; reasoning and tool calls are not", () => {
  assert.equal(isReadyEvent(assistant("c", 1, "pong")), true);
  assert.equal(isReadyEvent({ kind: "turn", chatId: "c", phase: "completed", actionable: false }), true);
  assert.equal(isReadyEvent({ kind: "permission_requested", chatId: "c", request: {}, actionable: false }), true);
  assert.equal(isReadyEvent(tool("c", 1)), false);
  assert.equal(isReadyEvent({ ...tool("c", 2), actionable: true }), false);
  assert.equal(isReadyEvent({ kind: "timeline", itemType: "reasoning", actionable: true } as any), false);
  const rec = queuedFromChatEvent(assistant("c", 5, "pong"), 1, Date.parse("2026-12-03T19:00:01.000Z"));
  assert.equal(rec.ingestLagMs, 1000);
});
