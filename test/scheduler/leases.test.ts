import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, writeFileSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { isBorrowed, relationOf } from "../../src/scheduler/addressing.ts";
import { BORROWER, LeaseBook, LeaseError, isActionable } from "../../src/scheduler/leases.ts";
import { migrateFromScheduler } from "../../src/scheduler/migrate.ts";
import { Registry } from "../../src/scheduler/registry.ts";
import { classifyRows, formatTable } from "../../src/scheduler/session.ts";
import { ctx, fixtureChats } from "./helpers.ts";

const AUD = "22222222-2222-4222-8222-222222222222";
const OTHER = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";

test("borrow requires a reason; borrow/release round trip keeps history; owner is always user", () => {
  const b = new LeaseBook();
  assert.throws(() => b.borrow(AUD, { reason: " " }), LeaseError);
  const l = b.borrow(AUD, { reason: "check audit result", task: "iac-audit", now: "T1" });
  assert.deepEqual([l.owner, l.borrowedBy, l.borrowedAt, l.releasedAt], ["user", BORROWER, "T1", null]);
  assert.equal(b.borrow(AUD, { reason: "still checking", now: "T2" }).borrowedAt, "T1", "re-borrow keeps borrowedAt");
  const r = b.release(AUD, { now: "T3" })!;
  assert.deepEqual([r.owner, r.borrowedBy, r.borrowedAt, r.releasedAt, r.releaseCause], ["user", null, "T1", "T3", "released"]);
  assert.equal(b.release(AUD), null, "releasing a free chat is a no-op");
  assert.equal(b.borrowedIds().size, 0);
});

test("releaseAll releases every lease with the given cause", () => {
  const b = new LeaseBook();
  b.borrow("a", { reason: "x" });
  b.borrow("b", { reason: "y" });
  assert.deepEqual(b.releaseAll({ cause: "ttl", now: "T9" }).sort(), ["a", "b"]);
  assert.ok([...b.read().values()].every((l) => l.borrowedBy === null && l.releasedAt === "T9" && l.releaseCause === "ttl"));
});

test("lease file is shared across instances (another process' borrow is visible)", () => {
  const p = join(mkdtempSync(join(tmpdir(), "lease-")), "leases.json");
  new LeaseBook(p).borrow(AUD, { reason: "cli borrow" });
  assert.ok(new LeaseBook(p).isBorrowed(AUD));
});

test("addressing: only borrowed chats have a relation; no implicit children, no agentbot_ prefix rule", () => {
  const c = ctx({ borrowed: new Set([AUD]) });
  assert.equal(isBorrowed({ id: AUD }, c), true);
  assert.equal(relationOf({ id: AUD }, c), "borrowed");
  assert.equal(relationOf({ id: "33333333-3333-4333-8333-333333333333" }, c), null); // child of AUD
  assert.equal(relationOf({ id: "agentbot_plan" }, c), null);
});

test("classifyRows: every chat is owner=user; borrowed ones flagged 'in use by paseo-agent'", () => {
  const { page1, page2 } = fixtureChats();
  const b = new LeaseBook();
  b.borrow(AUD, { reason: "read audit" });
  const rows = classifyRows([...page1, ...page2], ctx({ borrowed: b.borrowedIds() }), new Map(), b.read());
  assert.ok(rows.every((r) => r.owner === "user"));
  assert.deepEqual(rows.filter((r) => r.inUseByMe).map((r) => r.id), [AUD]);
  assert.equal(rows.find((r) => r.id === AUD)!.leaseReason, "read audit");
  assert.match(formatTable(rows), /in use by paseo-agent/);
  assert.doesNotMatch(formatTable(rows), /\bmine\b|\bother\b/);
});

test("registry v1 file loads as v2: owner user, not borrowed; applyLeases mirrors the book", () => {
  const dir = mkdtempSync(join(tmpdir(), "reg-"));
  const p = join(dir, "registry.json");
  writeFileSync(p, JSON.stringify({ version: 1, savedAt: "S", chats: { [AUD]: { id: AUD, title: "Auditor", status: "closed", parentId: null, labels: {}, updatedAt: "u", firstSeenAt: "f", lastSeenAt: "l", misses: 0, cursor: null, polledUpdatedAt: null, seenAttentionTs: null, seenPermissionIds: [] } }, recentlyRemoved: [] }));
  const reg = Registry.load(p);
  const e = reg.get(AUD)!;
  assert.deepEqual([e.owner, e.borrowedBy, e.borrowedAt, e.releasedAt], ["user", null, null, null]);
  const b = new LeaseBook();
  b.borrow(AUD, { reason: "r", now: "B" });
  reg.applyLeases(b.read());
  assert.equal(reg.borrowed().length, 1);
  reg.save("NOW");
  assert.equal(JSON.parse(readFileSync(p, "utf8")).version, 2);
  assert.equal(reg.resolveId("22222222"), AUD);
});

test("migrateFromScheduler: all chats user's, listed ones get a released historical lease", () => {
  const from = mkdtempSync(join(tmpdir(), "old-"));
  const to = mkdtempSync(join(tmpdir(), "new-"));
  const chat = (id: string) => ({ id, title: id, status: "idle", parentId: null, labels: {}, updatedAt: "u", firstSeenAt: "f", lastSeenAt: "l", misses: 0, cursor: null, polledUpdatedAt: null, seenAttentionTs: null, seenPermissionIds: [] });
  writeFileSync(join(from, "registry.json"), JSON.stringify({ version: 1, savedAt: "S", chats: { [AUD]: chat(AUD), [OTHER]: chat(OTHER) }, recentlyRemoved: [] }));
  const r = migrateFromScheduler({ fromStateDir: from, toStateDir: to, borrowed: ["22222222", "deadbeef"], borrowedAt: "BA", releasedAt: "RA", reason: "session" });
  assert.deepEqual(r.unresolved, ["deadbeef"]);
  const a = r.registry.get(AUD)!;
  const o = r.registry.get(OTHER)!;
  assert.deepEqual([a.owner, a.borrowedBy, a.borrowedAt, a.releasedAt], ["user", null, "BA", "RA"]);
  assert.deepEqual([o.owner, o.borrowedBy, o.borrowedAt, o.releasedAt], ["user", null, null, null]);
  assert.equal(r.leases.borrowedIds().size, 0);
});

test("isActionable: stream item with a missing epoch still counts as after the activation cursor", () => {
  const lease = {
    chatId: "c", owner: "user", borrowedBy: "paseo-agent", borrowedAt: "2026-01-01T00:00:00.000Z",
    releasedAt: null, reason: "t", task: null, releaseCause: null, contextWindow: 20,
    contextCursor: { epoch: "e", seq: 10 }, activatedAt: "2026-01-01T00:00:01.000Z",
    activationCursor: { epoch: "e", seq: 10 }, activationReason: "from now",
    autoActivate: { onMention: false, onOwnPromptFinish: false },
  };
  assert.equal(isActionable(lease as any, { epoch: "e", seq: 10 }), false);
  assert.equal(isActionable(lease as any, { epoch: "e", seq: 11 }), true);
  assert.equal(isActionable(lease as any, { epoch: "", seq: 11 }), true, "live events with a blank epoch stay actionable");
  assert.equal(isActionable(lease as any, { seq: 11 }), true);
});
