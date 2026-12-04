import { test } from "node:test";
import assert from "node:assert/strict";
import { TimeoutError, connectWithDeadline, nextBackoff, withTimeout } from "../../src/scheduler/timeouts.ts";

test("withTimeout: resolves before the deadline", async () => {
  assert.equal(await withTimeout(Promise.resolve(7), 1000, "rpc:x"), 7);
});

test("withTimeout: rejects with a stage-labelled TimeoutError and does not hang", async () => {
  const t0 = Date.now();
  const hung = new Promise(() => {});
  await assert.rejects(withTimeout(hung, 40, "handshake"), (e: any) => {
    assert.ok(e instanceof TimeoutError);
    assert.equal(e.stage, "handshake");
    assert.equal(e.timeoutMs, 40);
    assert.match(e.message, /^handshake: timed out after 40ms$/);
    return true;
  });
  assert.ok(Date.now() - t0 < 500, "must not hang past the deadline");
});

test("connectWithDeadline: on timeout, close() is called and the client is not reused", async () => {
  let closed = 0;
  const hung = () => new Promise<void>(() => {});
  await assert.rejects(connectWithDeadline(hung, async () => { closed++; }, 30, "handshake"), (e: any) => {
    assert.equal(e.stage, "handshake");
    return true;
  });
  assert.equal(closed, 1);
});

test("connectWithDeadline: close runs even when connect itself rejects", async () => {
  let closed = 0;
  await assert.rejects(
    connectWithDeadline(() => Promise.reject(new Error("boom")), async () => { closed++; }, 1000, "handshake"),
    /boom/,
  );
  assert.equal(closed, 1);
});

test("nextBackoff doubles and caps", () => {
  assert.equal(nextBackoff(0, 1000, 8000), 1000);
  assert.equal(nextBackoff(1000, 1000, 8000), 2000);
  assert.equal(nextBackoff(8000, 1000, 8000), 8000);
});
