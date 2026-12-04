import { test } from "node:test";
import assert from "node:assert/strict";
import { PaseoTimeoutError, PaseoStageError } from "../../src/client/errors.ts";
import type { PaseoSession, EventSubscription } from "../../src/client/session.ts";
import {
  FAULT_THRESHOLD,
  SessionWatchdog,
  backoffDelay,
  classifyError,
} from "../../src/client/watchdog.ts";

test("backoff schedule: exponential with jitter, capped at 60s", () => {
  const min = [...Array(8)].map((_, i) => backoffDelay(i, { baseMs: 1000, maxMs: 60_000, random: () => 0 }));
  const max = [...Array(8)].map((_, i) => backoffDelay(i, { baseMs: 1000, maxMs: 60_000, random: () => 1 }));
  assert.deepEqual(min, [500, 1000, 2000, 4000, 8000, 16000, 30000, 30000]);
  assert.ok(max[0] >= 999 && max[0] <= 1000);
  assert.ok(max[1] >= 1999 && max[1] <= 2000);
  assert.equal(max[6], 60_000);
  assert.equal(max[7], 60_000);
  assert.ok(min.every((d, i) => d <= max[i]));
});

test("classifyError: network vs timeout vs auth vs application", () => {
  const net = classifyError(new PaseoStageError("tcp", "connect ECONNREFUSED", { code: "ECONNREFUSED" }));
  assert.equal(net.class, "network");
  const drop = classifyError(new Error("WebSocket is already in CLOSING or CLOSED state"));
  assert.equal(drop.class, "network");
  const to = classifyError(new PaseoTimeoutError("connect", 15_000, "watchdog session open"));
  assert.equal(to.class, "timeout");
  const auth = classifyError(new PaseoStageError("auth", "authentication failed: Incorrect password", { retryable: false }));
  assert.equal(auth.class, "auth");
  const app = classifyError(Object.assign(new Error("Cannot read properties of undefined"), { name: "TypeError" }));
  assert.equal(app.class, "application");
  assert.ok(app.stack || app.message);
});

function fakeClock() {
  let now = 1_000_000;
  const sleeps: { until: number; resolve: () => void }[] = [];
  return {
    now: () => now,
    sleep(ms: number) {
      return new Promise<void>((resolve) => { sleeps.push({ until: now + ms, resolve }); });
    },
    async advance(ms: number) {
      now += ms;
      const due = sleeps.filter((s) => s.until <= now);
      for (const s of due) {
        const i = sleeps.indexOf(s);
        if (i >= 0) sleeps.splice(i, 1);
        s.resolve();
      }
      await new Promise((r) => setImmediate(r));
    },
    pending(): number {
      return sleeps.length;
    },
  };
}

function mockSession(ctl: { status?: string; ping?: () => Promise<{ rttMs: number }>; subs?: Array<{ chatId: string; cursor: unknown }> } = {}): PaseoSession {
  const listeners: Array<(r: string) => void> = [];
  const s: any = {
    isOpen: true,
    closeReason: null,
    allowWrites: false,
    config: { password: () => "secret-pw-xyz-should-never-appear" },
    adoptBorrowed: () => [],
    connectionState: () => ({ status: ctl.status ?? "connected" }),
    ping: ctl.ping ?? (async () => ({ rttMs: 1 })),
    close: async (reason: string) => {
      s.isOpen = false;
      s.closeReason = reason;
      for (const cb of listeners) cb(reason);
    },
    onClose: (cb: (r: string) => void) => { listeners.push(cb); return () => {}; },
    subscribe: (chatId: string, _handler: unknown, opts: { cursor?: unknown } = {}): EventSubscription => {
      ctl.subs?.push({ chatId, cursor: opts.cursor ?? null });
      return { chatId, ready: Promise.resolve(), cursor: () => (opts.cursor as any) ?? null, close: async () => {} };
    },
  };
  return s as PaseoSession;
}

test("silent stall over 30s (fake timers): tears down and reconnects with cause stale", async () => {
  const clock = fakeClock();
  const logs: Record<string, unknown>[] = [];
  let opens = 0;
  const wd = new SessionWatchdog({
    open: async () => { opens += 1; return mockSession(); },
    clock,
    staleMs: 30_000,
    pingIntervalMs: 10_000,
    attemptTimeoutMs: 15_000,
    logFile: null,
    log: (e) => logs.push(e),
    backoff: { baseMs: 1_000, maxMs: 60_000, random: () => 0 },
  });
  await wd.start();
  assert.equal(opens, 1);
  assert.ok(logs.some((e) => e.event === "reconnect" && e.cause === "start" && e.result === "ok"));
  await clock.advance(31_000);
  await clock.advance(500); // let the throw/reconnect run
  await clock.advance(500);
  const stale = logs.filter((e) => e.cause === "stale" || (e.event === "reconnect" && String(e.cause ?? "").includes("stale")));
  assert.ok(stale.length >= 1, `expected stale reconnect, logs=${JSON.stringify(logs)}`);
  assert.ok(opens >= 2, `expected a second open, got ${opens}`);
  assert.ok(logs.every((e) => !JSON.stringify(e).includes("secret-pw-xyz-should-never-appear")));
  await wd.stop();
});

test("repeated non-network failure (same exception three times) is logged as fault and then a fresh client is opened", async () => {
  const clock = fakeClock();
  const logs: Record<string, unknown>[] = [];
  let opens = 0;
  const boom = () => {
    const e = new TypeError("Cannot read properties of undefined (reading 'slice')");
    Error.captureStackTrace?.(e);
    throw e;
  };
  const wd = new SessionWatchdog({
    open: async () => {
      opens += 1;
      if (opens <= FAULT_THRESHOLD) boom();
      return mockSession();
    },
    clock,
    logFile: null,
    log: (e) => logs.push(e),
    backoff: { baseMs: 100, maxMs: 60_000, random: () => 0 },
    attemptTimeoutMs: 15_000,
    staleMs: 30_000,
  });
  const started = wd.start();
  // First three opens fail; advance backoff between them, then the fourth succeeds.
  for (let i = 0; i < 20 && !logs.some((e) => e.event === "reconnect" && e.result === "ok"); i++) {
    await new Promise((r) => setImmediate(r));
    await clock.advance(1_000);
  }
  await started;
  const faults = logs.filter((e) => e.event === "fault");
  assert.equal(faults.length, 1);
  assert.equal(faults[0].count, FAULT_THRESHOLD);
  assert.equal(faults[0].result, "fresh-client");
  assert.equal(faults[0].name, "TypeError");
  assert.ok(String(faults[0].stack ?? "").includes("TypeError") || String(faults[0].message).includes("Cannot read properties"));
  assert.equal(opens, FAULT_THRESHOLD + 1);
  assert.ok(logs.every((e) => !JSON.stringify(e).includes("secret-pw-xyz-should-never-appear")));
  await wd.stop();
});

test("reconnect re-subscribes from the last seen cursor (no history replay before it)", async () => {
  const clock = fakeClock();
  const subs: Array<{ chatId: string; cursor: unknown }> = [];
  let opens = 0;
  const sessions: PaseoSession[] = [];
  const wd = new SessionWatchdog({
    open: async () => {
      opens += 1;
      const s = mockSession({ subs });
      sessions.push(s);
      return s;
    },
    clock,
    logFile: null,
    log: () => {},
    backoff: { baseMs: 50, maxMs: 60_000, random: () => 0 },
    staleMs: 30_000,
    pingIntervalMs: 10_000,
  });
  await wd.start();
  wd.follow("11111111-1111-4111-8111-111111111111", () => {}, { cursor: { epoch: "e", seq: 10 } });
  assert.equal(subs.length, 1);
  assert.deepEqual(subs[0].cursor, { epoch: "e", seq: 10 });
  await wd.forceReconnect("test-drop");
  await clock.advance(1_000);
  await new Promise((r) => setImmediate(r));
  await clock.advance(1_000);
  assert.ok(opens >= 2, `opens=${opens}`);
  assert.ok(subs.some((s) => s.cursor && (s.cursor as any).seq === 10), `subs=${JSON.stringify(subs)}`);
  await wd.stop();
});
