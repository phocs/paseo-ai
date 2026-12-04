import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync, existsSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DurableQueue } from "../../src/client/durable-queue.ts";
import { waitForReady } from "../../src/client/queue-wait.ts";
import type { ChatEvent } from "../../src/client/events.ts";

const dir = () => mkdtempSync(join(tmpdir(), "qw-"));
const assistant = (chatId: string, seq: number, text: string): ChatEvent => ({
  kind: "timeline", chatId, seq, epoch: "e", itemType: "assistant_message", item: { text },
  timestamp: new Date().toISOString(), actionable: true,
});
const tool = (chatId: string, seq: number): ChatEvent => ({
  kind: "timeline", chatId, seq, epoch: "e", itemType: "tool_call", item: {}, actionable: false,
});

test("append of a ready event touches ready.signal", () => {
  const d = dir();
  const q = new DurableQueue(d);
  assert.equal(existsSync(q.signalPath), false);
  q.append(tool("c", 1));
  assert.equal(existsSync(q.signalPath), false, "non-ready must not signal");
  q.append(assistant("c", 2, "pong"));
  assert.equal(existsSync(q.signalPath), true);
  const sig = JSON.parse(readFileSync(q.signalPath, "utf8"));
  assert.equal(sig.id, 2);
  assert.equal(sig.chatId, "c");
  rmSync(d, { recursive: true, force: true });
});

test("waitForReady: wakes within 2s when a ready event is appended (fs.watch, not a poll)", async () => {
  const d = dir();
  const q = new DurableQueue(d);
  // Start waiting on an empty queue.
  const pending = waitForReady({ stateDir: d, timeoutMs: 3000 });
  // Let the watcher attach before we append.
  await new Promise((r) => setTimeout(r, 40));
  const t0 = Date.now();
  q.append(assistant("chat-a", 1, "hello surface"));
  const hit = await pending;
  const dt = Date.now() - t0;
  assert.ok(hit, "should have woken on ready append");
  assert.equal(hit!.length, 1);
  assert.equal(hit![0]!.summary, "hello surface");
  assert.ok(dt < 2000, `surface latency ${dt}ms must be under 2s (event-driven)`);
  // Drain cursor advanced.
  assert.equal(new DurableQueue(d).drainCursor().lastId, hit![0]!.id);
  // Second wait times out (nothing pending).
  const timed = await waitForReady({ stateDir: d, timeoutMs: 120 });
  assert.equal(timed, null);
  rmSync(d, { recursive: true, force: true });
});

test("waitForReady: non-ready appends do not deliver; ready does", async () => {
  const d = dir();
  const q = new DurableQueue(d);
  const pending = waitForReady({ stateDir: d, timeoutMs: 2500 });
  await new Promise((r) => setTimeout(r, 30));
  q.append(tool("c", 1));
  await new Promise((r) => setTimeout(r, 60));
  q.append(assistant("c", 2, "now ready"));
  const hit = await pending;
  assert.ok(hit);
  assert.equal(hit!.length, 1);
  assert.equal(hit![0]!.summary, "now ready");
  rmSync(d, { recursive: true, force: true });
});

test("waitForReady: injectable watchFactory is deterministic (no real fs.watch race)", async () => {
  const d = dir();
  let fire: (() => void) | null = null;
  const pending = waitForReady({
    stateDir: d,
    timeoutMs: 2000,
    watchFactory: (_paths, onChange) => {
      fire = onChange;
      return () => { fire = null; };
    },
  });
  // Simulate an append, then fire the watcher callback (as fs.watch would).
  const q = new DurableQueue(d);
  q.append(assistant("c", 1, "injected"));
  assert.ok(fire, "watchFactory should have registered");
  fire!();
  const hit = await pending;
  assert.ok(hit);
  assert.equal(hit![0]!.summary, "injected");
  rmSync(d, { recursive: true, force: true });
});

test("waitForReady: already-pending ready events return immediately without waiting", async () => {
  const d = dir();
  const q = new DurableQueue(d);
  q.append(assistant("c", 1, "already there"));
  const t0 = Date.now();
  const hit = await waitForReady({ stateDir: d, timeoutMs: 2000 });
  const dt = Date.now() - t0;
  assert.ok(hit);
  assert.equal(hit![0]!.summary, "already there");
  assert.ok(dt < 200, `immediate return took ${dt}ms`);
  rmSync(d, { recursive: true, force: true });
});
