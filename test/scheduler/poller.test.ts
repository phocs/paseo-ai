import { test } from "node:test";
import assert from "node:assert/strict";
import { normalizeTimelinePayload } from "../../src/scheduler/api.ts";
import { pollOnce } from "../../src/scheduler/poller.ts";
import { Registry } from "../../src/scheduler/registry.ts";
import { FakeApi, GA, ctx, fixture, fixtureChats, page, row } from "./helpers.ts";

const { page1, page2 } = fixtureChats();
const all = [...page1, ...page2];
const opts = { timelinePageLimit: 50 };
const CHILD = "33333333-3333-4333-8333-333333333333"; // child of GA
// All chats are the user's; these are the ones paseo-agent has borrowed (leases).
const mineAll = () => ctx({ borrowed: new Set([GA, CHILD, "55555555-5555-4555-8555-555555555555"]) });

async function setup() {
  const api = new FakeApi();
  const reg = new Registry();
  reg.reconcile(all, "T0");
  return { api, reg };
}

test("first sight baselines the cursor and emits no history", async () => {
  const { api, reg } = await setup();
  api.timelines.set(GA, (c) => page(c ? [row("assistant_message", "hello agentbot", 3)] : [], 7));
  const r = await pollOnce(api, reg, all, mineAll(), opts);
  assert.equal(r.events.length, 0);
  assert.deepEqual(reg.get(GA)!.cursor, { epoch: "e", seq: 7 });
  assert.ok(api.timelineCalls.every((c) => c.cursor === null));
});

test("only rows addressed to me are forwarded; the rest of the transcript is ignored", async () => {
  const { api, reg } = await setup();
  await pollOnce(api, reg, all, mineAll(), opts); // baseline
  const bumped = all.map((c) => (c.id === GA ? { ...c, updatedAt: "2026-12-04T02:00:00Z" } : c));
  api.timelines.set(GA, () =>
    page(normalizeTimelinePayload(fixture("timeline-after.json")).rows, 12),
  );
  const r = await pollOnce(api, reg, bumped, mineAll(), opts);
  // fixture rows: user_message mentioning agentbot (ignored), reasoning mentioning agentbot (ignored),
  // assistant_message mentioning "stakeholder" (forwarded)
  assert.equal(r.events.length, 1);
  assert.equal(r.events[0].kind, "mention");
  assert.match(r.events[0].text, /stakeholder/);
  assert.equal(r.events[0].id, `${GA}:mention:12`);
  assert.deepEqual(reg.get(GA)!.cursor, { epoch: "e", seq: 12 });
});

test("timeline is fetched only for chats whose updatedAt moved (cheap gating)", async () => {
  const { api, reg } = await setup();
  await pollOnce(api, reg, all, mineAll(), opts);
  api.timelineCalls.length = 0;
  await pollOnce(api, reg, all, mineAll(), opts);
  assert.equal(api.timelineCalls.length, 0);
  const bumped = all.map((c) => (c.id === CHILD ? { ...c, updatedAt: "2026-12-04T03:00:00Z" } : c));
  await pollOnce(api, reg, bumped, mineAll(), opts);
  assert.deepEqual(api.timelineCalls.map((c) => c.id), [CHILD]);
  assert.deepEqual(api.timelineCalls[0].cursor, reg.get(CHILD)!.cursor);
});

test("events are not re-delivered: same rows twice yield one event", async () => {
  const { api, reg } = await setup();
  await pollOnce(api, reg, all, mineAll(), opts);
  const bumped = all.map((c) => (c.id === GA ? { ...c, updatedAt: "X1" } : c));
  let calls = 0;
  api.timelines.set(GA, (cur) => (calls++ === 0 ? page([row("assistant_message", "ping paseo-agent", 20)], 20) : page([], cur!.seq)));
  const r1 = await pollOnce(api, reg, bumped, mineAll(), opts);
  const r2 = await pollOnce(api, reg, bumped.map((c) => (c.id === GA ? { ...c, updatedAt: "X2" } : c)), mineAll(), opts);
  assert.equal(r1.events.length, 1);
  assert.equal(r2.events.length, 0);
});

test("finished turn: urgent-eligible only on borrowed chats; history on first sight is silent", async () => {
  const { api, reg } = await setup();
  const watched = ctx({ borrowed: new Set([CHILD]) });
  const r0 = await pollOnce(api, reg, all, watched, opts);
  assert.equal(r0.events.length, 0); // existing attentionTimestamp is history
  const fresh = all.map((c) => (c.id === CHILD ? { ...c, attentionTimestamp: "2026-12-04T05:00:00Z", attentionReason: "finished" as const, updatedAt: "U" } : c));
  api.timelines.set(CHILD, () => page([row("assistant_message", "all done, results attached", 30)], 30));
  const r1 = await pollOnce(api, reg, fresh, watched, opts);
  const fin = r1.events.filter((e) => e.kind === "finished");
  assert.equal(fin.length, 1);
  assert.equal(fin[0].reason, "borrowed");
  assert.match(fin[0].text, /all done/);
  // same chat not borrowed -> the user's, never fetched
  const { api: api2, reg: reg2 } = await setup();
  await pollOnce(api2, reg2, all, ctx(), opts);
  const r2 = await pollOnce(api2, reg2, fresh, ctx(), opts);
  assert.equal(r2.events.filter((e) => e.kind === "finished").length, 0);
  assert.equal(api2.timelineCalls.length, 0);
});

test("a borrowed chat surfaces pending permissions once; children of a borrowed chat are NOT borrowed", async () => {
  const { api, reg } = await setup();
  const lease = ctx({ borrowed: new Set([CHILD]) });
  await pollOnce(api, reg, all, lease, opts);
  const withPerm = all.map((c) =>
    c.id === CHILD ? { ...c, pendingPermissions: [{ id: "perm1", kind: "question", title: "Deploy to prod?" }] } : c,
  );
  const r1 = await pollOnce(api, reg, withPerm, lease, opts);
  assert.equal(r1.events.length, 1);
  assert.equal(r1.events[0].kind, "permission");
  assert.equal(r1.events[0].reason, "borrowed");
  const r2 = await pollOnce(api, reg, withPerm, lease, opts);
  assert.equal(r2.events.length, 0);
  // borrowing the parent does not borrow its children
  const { api: api2, reg: reg2 } = await setup();
  const parentOnly = ctx({ borrowed: new Set([GA]) });
  await pollOnce(api2, reg2, all, parentOnly, opts);
  api2.timelineCalls.length = 0;
  const r3 = await pollOnce(api2, reg2, withPerm.map((c) => (c.id === CHILD ? { ...c, updatedAt: "C" } : c)), parentOnly, opts);
  assert.equal(r3.events.length, 0);
  assert.ok(!api2.timelineCalls.some((c) => c.id === CHILD));
});

test("a chat that is not borrowed is never timeline-fetched or forwarded, even if a permission mentions me", async () => {
  const { api, reg } = await setup();
  const empty = ctx(); // nothing borrowed: every chat stays in the user's pool
  await pollOnce(api, reg, all, empty, opts);
  const p = (title: string) => all.map((c) => (c.id === GA ? { ...c, pendingPermissions: [{ id: title, kind: "tool", title }] } : c));
  api.timelineCalls.length = 0;
  assert.equal((await pollOnce(api, reg, p("ask agentbot to approve"), empty, opts)).events.length, 0);
  assert.equal(api.timelineCalls.length, 0, "must not fetch timelines of chats that are not borrowed");
});

test("reset / stale cursor re-baselines silently instead of replaying", async () => {
  const { api, reg } = await setup();
  await pollOnce(api, reg, all, mineAll(), opts);
  api.timelines.set(GA, () => page([row("assistant_message", "agentbot old stuff", 1)], 3, { reset: true }));
  const r = await pollOnce(api, reg, all.map((c) => (c.id === GA ? { ...c, updatedAt: "R" } : c)), mineAll(), opts);
  assert.equal(r.events.length, 0);
  assert.deepEqual(reg.get(GA)!.cursor, { epoch: "e", seq: 3 });
});

test("one failing chat does not block others; cursor is kept so rows are retried", async () => {
  const { api, reg } = await setup();
  await pollOnce(api, reg, all, mineAll(), opts);
  const before = reg.get(GA)!.cursor;
  api.timelines.set(GA, () => new Error("socket hang up"));
  api.timelines.set(CHILD, () => page([row("assistant_message", "agentbot?", 9)], 9));
  const bumped = all.map((c) => (c.id === GA || c.id === CHILD ? { ...c, updatedAt: "Z" } : c));
  const r = await pollOnce(api, reg, bumped, mineAll(), opts);
  assert.equal(r.errors.length, 1);
  assert.equal(r.events.length, 1);
  assert.deepEqual(reg.get(GA)!.cursor, before);
  assert.equal(reg.get(GA)!.polledUpdatedAt, "2026-12-04T00:38:02.582Z"); // not advanced -> retried
});

test("'agent not found' on timeline fetch removes the chat from the registry", async () => {
  const { api, reg } = await setup();
  await pollOnce(api, reg, all, mineAll(), opts);
  api.timelines.set(GA, () => new Error("Agent not found"));
  await pollOnce(api, reg, all.map((c) => (c.id === GA ? { ...c, updatedAt: "N" } : c)), mineAll(), opts);
  assert.equal(reg.get(GA), undefined);
});
