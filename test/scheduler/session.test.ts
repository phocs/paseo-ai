import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, existsSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { FatalApiError } from "../../src/scheduler/api.ts";
import { loadConfig } from "../../src/scheduler/config.ts";
import { Session } from "../../src/scheduler/session.ts";
import { TimeoutError } from "../../src/scheduler/timeouts.ts";
import { FakeApi, GA, fixtureChats, page, row } from "./helpers.ts";

const { page1, page2 } = fixtureChats();
const CHILD = "33333333-3333-4333-8333-333333333333";
const OTHER = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"; // never borrowed: stays in the user's pool

function cfg(dir: string, extra: Record<string, string> = {}) {
  return loadConfig({
    repoRoot: dir, envFile: "/nonexistent",
    env: {
      PASEO_API_URL: "h:1", PASEO_API_PASSWORD: "pw-secret-1",
      SCHEDULER_STATE_DIR: dir,
      SCHEDULER_SESSION_TTL_MS: "0",
      ...extra,
    },
  });
}

test("session --once: discovery once, timelines only for borrowed chats, detach releases leases", async () => {
  const dir = mkdtempSync(join(tmpdir(), "ses-"));
  const api = new FakeApi();
  api.setPages(page1, page2);
  api.timelines.set(CHILD, () => page([row("assistant_message", "Stakeholder, do you approve?", 4)], 4));
  const s = new Session(cfg(dir), { connect: async () => api });
  s.leases.borrow(GA, { reason: "t" });
  s.leases.borrow(CHILD, { reason: "t" });
  const r = await s.open({ subscribe: false });
  assert.equal(r.rows.length, 5);
  assert.equal(r.total, 5);
  assert.equal(r.inUse, 2);
  assert.ok(r.rows.every((x) => x.owner === "user"), "every chat is the user's");
  assert.equal(r.rows.find((x) => x.id === OTHER)?.inUseByMe, false);
  assert.equal(r.rows.find((x) => x.id === GA)?.inUseByMe, true);
  assert.ok(!api.timelineCalls.some((c) => c.id === OTHER), "must not fetch timelines of chats not borrowed");
  assert.ok(api.timelineCalls.some((c) => c.id === GA || c.id === CHILD));
  await s.detach();
  assert.equal(s.status.stage, "detached");
  assert.equal(s.status.state, "stopped");
  assert.equal(s.leases.borrowedIds().size, 0, "detach releases every lease");
  assert.equal(s.leases.get(GA)?.releaseCause, "session-closed");
  assert.ok(s.registry.list().every((e) => e.owner === "user" && e.borrowedBy === null));
});

test("session live: subscribes only to borrowed chats; borrow/release adjust subscriptions; close unsubscribes", async () => {
  const dir = mkdtempSync(join(tmpdir(), "ses-"));
  const api = new FakeApi();
  api.setPages([...page1, ...page2]);
  const s = new Session(cfg(dir, { SCHEDULER_SESSION_TTL_MS: "60000" }), { connect: async () => api });
  s.leases.borrow(CHILD, { reason: "t" });
  s.leases.activate(CHILD, { reason: "t", now: "1970-01-01T00:00:00.000Z" });
  const r = await s.open({ subscribe: true });
  assert.deepEqual(r.subscribed, [CHILD]);
  // borrow during the session -> subscribed; release -> unsubscribed
  await s.borrow(GA.slice(0, 8), "look at the auditor");
  assert.ok((api.timelineHandlers.get(GA)?.length ?? 0) > 0);
  await s.release(GA);
  assert.equal(api.timelineHandlers.get(GA)?.length ?? 0, 0);
  assert.equal(s.registry.get(GA)?.borrowedBy, null);
  assert.ok(s.registry.get(GA)?.releasedAt);
  await assert.rejects(s.borrow("zzzz", "nope"), /unknown or ambiguous/);
  assert.equal(api.timelineHandlers.get(OTHER)?.length ?? 0, 0);
  api.emitTimeline(CHILD, { kind: "rows", rows: [row("assistant_message", "paseo-agent, please confirm?", 99)], endCursor: { epoch: "e", seq: 99 } });
  // give the async route a tick
  await new Promise((res) => setTimeout(res, 20));
  assert.ok(s.status.counters.urgent + s.status.counters.deferred >= 1);
  const before = api.timelineHandlers.get(CHILD)?.length ?? 0;
  await s.detach();
  assert.equal(api.timelineHandlers.get(CHILD)?.length ?? 0, 0);
  assert.ok(before > 0);
});

test("session open connect failure is stage-labelled, detaches, does not leave a client", async () => {
  const dir = mkdtempSync(join(tmpdir(), "ses-"));
  const s = new Session(cfg(dir), { connect: async () => { throw new TimeoutError("handshake", 15); } });
  await assert.rejects(s.open({ subscribe: false }), (e: any) => e instanceof TimeoutError && e.stage === "handshake");
  assert.equal(s.status.stage, "detached");
});

test("fatal auth on reconnect exits 2 and detaches", async () => {
  const dir = mkdtempSync(join(tmpdir(), "ses-"));
  let n = 0;
  const connect = async () => {
    n++;
    if (n === 1) {
      const api = new FakeApi();
      api.setPages([...page1, ...page2]);
      return api;
    }
    throw new FatalApiError("auth: Incorrect password");
  };
  const s = new Session(cfg(dir, { SCHEDULER_SESSION_TTL_MS: "5000", SCHEDULER_RECONNECT_BASE_MS: "10" }), { connect });
  s.leases.borrow(GA, { reason: "t" });
  const r = await s.open({ subscribe: true });
  assert.equal(r.inUse, 1);
  // drop the client as if the socket died
  await (s as any).api.close();
  (s as any).api = null;
  const code = await s.runAttached();
  assert.equal(code, 2);
  assert.equal(s.status.state, "fatal");
  assert.ok(!JSON.stringify(s.status).includes("pw-secret-1"));
  assert.equal(s.leases.get(GA)?.releaseCause, "fatal");
});

test("TTL expiry auto-releases every borrowed chat (cause ttl)", async () => {
  const dir = mkdtempSync(join(tmpdir(), "ses-"));
  const api = new FakeApi();
  api.setPages([...page1, ...page2]);
  const s = new Session(cfg(dir, { SCHEDULER_SESSION_TTL_MS: "150" }), { connect: async () => api });
  s.leases.borrow(GA, { reason: "t" });
  await s.open({ subscribe: true });
  assert.equal(await s.runAttached(), 0);
  assert.equal(s.leases.borrowedIds().size, 0);
  assert.equal(s.leases.get(GA)?.releaseCause, "ttl");
  assert.equal(api.timelineHandlers.get(GA)?.length ?? 0, 0);
});

test("activation model: borrow gives context only; nothing routed before activate(); routed after; mention auto-activation is opt-in", async () => {
  const dir = mkdtempSync(join(tmpdir(), "ses-"));
  const api = new FakeApi();
  api.setPages([...page1, ...page2]);
  const s = new Session(cfg(dir, { SCHEDULER_SESSION_TTL_MS: "60000" }), { connect: async () => api });
  s.leases.borrow(CHILD, { reason: "look" });
  await s.open({ subscribe: true });
  const routedCount = () => s.status.counters.urgent + s.status.counters.deferred;
  // borrowed, not activated: a blocking question is NOT routed
  api.emitTimeline(CHILD, { kind: "rows", rows: [row("assistant_message", "paseo-agent, please confirm?", 50, { timestamp: new Date().toISOString() })], endCursor: { epoch: "e", seq: 50 } });
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(routedCount(), 0, "nothing routed before activate()");
  await s.activate(CHILD, "agent is now working on it", { epoch: "", seq: 50 });
  api.emitTimeline(CHILD, { kind: "rows", rows: [row("assistant_message", "paseo-agent, please confirm again?", 51, { timestamp: new Date().toISOString() })], endCursor: { epoch: "e", seq: 51 } });
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(routedCount(), 1, "routed after activate()");

  // re-borrow resets activation; with onMention opt-in, a new mention auto-activates and is routed
  await s.release(CHILD);
  s.leases.borrow(CHILD, { reason: "again", autoActivate: { onMention: true } });
  await s.syncLeases();
  assert.equal(s.leases.get(CHILD)?.activatedAt, null, "re-borrow resets activation");
  api.emitTimeline(CHILD, { kind: "rows", rows: [row("assistant_message", "just chatting", 60, { timestamp: new Date().toISOString() })], endCursor: { epoch: "e", seq: 60 } });
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(routedCount(), 1, "non-mention not routed while not activated");
  api.emitTimeline(CHILD, { kind: "rows", rows: [row("assistant_message", "paseo-agent can you take this?", 61, { timestamp: new Date().toISOString() })], endCursor: { epoch: "e", seq: 61 } });
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(routedCount(), 2, "mention auto-activates and is routed");
  assert.ok(s.leases.get(CHILD)?.activatedAt);
  assert.equal(s.leases.get(CHILD)?.activationReason, "auto-activated:mention");
  await s.detach();
});
