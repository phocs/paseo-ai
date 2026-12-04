import { test } from "node:test";
import assert from "node:assert/strict";
import { EventQueue } from "../../src/client/queue.ts";

test("push is synchronous and never waits on the consumer; pull is one at a time, in order", async () => {
  const q = new EventQueue<number>(8);
  q.push(1);
  q.push(2);
  q.push(3);
  assert.equal(q.size, 3);
  assert.equal(await q.pull(), 1);
  assert.equal(await q.pull(), 2);
  assert.equal(await q.pull(), 3);
  assert.equal(q.size, 0);
  const later = q.pull();
  let resolved = false;
  void later.then(() => { resolved = true; });
  await new Promise((r) => setImmediate(r));
  assert.equal(resolved, false, "pull waits when empty (does not block push)");
  q.push(4);
  assert.equal(await later, 4);
  assert.equal(q.size, 0);
});

test("bounded queue drops the oldest without blocking the producer", () => {
  const evicted: number[] = [];
  const q = new EventQueue<number>(3, (_n, item) => evicted.push(item));
  q.push(1); q.push(2); q.push(3); q.push(4); q.push(5);
  assert.equal(q.size, 3);
  assert.equal(q.dropped, 2);
  assert.deepEqual(evicted, [1, 2]);
  assert.equal(q.tryPull(), 3);
  assert.equal(q.tryPull(), 4);
  assert.equal(q.tryPull(), 5);
  assert.equal(q.tryPull(), null);
});
