import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { FatalApiError, normalizeSnapshot } from "../../src/scheduler/api.ts";
import { discover, listAllChats } from "../../src/scheduler/discovery.ts";
import { Registry } from "../../src/scheduler/registry.ts";
import { FakeApi, fixtureChats } from "./helpers.ts";

const { page1, page2 } = fixtureChats();
const opts = { pageSize: 3, includeBackground: true };

test("listAllChats follows pagination and de-duplicates", async () => {
  const api = new FakeApi();
  api.setPages(page1, [page1[2], ...page2]); // duplicate across pages
  const chats = await listAllChats(api, opts);
  assert.equal(chats.length, 5);
  assert.equal(api.listCalls, 2);
});

test("discover() registers every chat and persists the registry", async () => {
  const api = new FakeApi();
  api.setPages(page1, page2);
  const path = join(mkdtempSync(join(tmpdir(), "disc-")), "registry.json");
  const reg = new Registry({ path });
  const { diff } = await discover(api, reg, { ...opts, now: "T1" });
  assert.equal(diff.added.length, 5);
  assert.equal(Registry.load(path).chats.size, 5);
});

test("a listing that fails on page 2 leaves the registry untouched (no false removals)", async () => {
  const api = new FakeApi();
  api.setPages(page1, page2);
  const reg = new Registry({ removeAfterMisses: 1 });
  await discover(api, reg, opts);
  api.listCalls = 0;
  api.failListAtCall = 2;
  await assert.rejects(discover(api, reg, opts), /boom/);
  assert.equal(reg.chats.size, 5);
  assert.ok([...reg.chats.values()].every((c) => c.misses === 0));
});

test("chats destroyed between runs are removed; new ones appear (ephemeral chats)", async () => {
  const api = new FakeApi();
  const reg = new Registry({ removeAfterMisses: 1 });
  api.setPages([...page1, ...page2]);
  await discover(api, reg, opts);
  const fresh = normalizeSnapshot({ ...(page1[0] as any), id: "new-chat-1", title: "fresh", labels: {} });
  api.setPages([fresh, ...page2.slice(1)]);
  const { diff } = await discover(api, reg, opts);
  assert.deepEqual(diff.added.map((c) => c.id), ["new-chat-1"]);
  assert.equal(diff.removed.length, 4);
  assert.deepEqual([...reg.chats.keys()].sort(), ["new-chat-1", page2[1].id].sort());
});

test("repeating page cursor is rejected instead of looping forever", async () => {
  const api: any = { listChatsPage: async () => ({ chats: [], nextCursor: "same" }), close: async () => {} };
  await assert.rejects(listAllChats(api, opts), /same page cursor/);
});

test("normalizeSnapshot tolerates both full snapshots and compact list items", () => {
  const compact = normalizeSnapshot({ id: "x", shortId: "x", title: null, status: "idle", updatedAt: "t", labels: { "paseo.parent-agent-id": "p" } });
  assert.equal(compact.parentId, "p");
  assert.deepEqual(compact.pendingPermissions, []);
  assert.equal(compact.archivedAt, null);
});

test("FatalApiError is distinguishable (auth failures must not be retried)", () => {
  assert.ok(new FatalApiError("x") instanceof Error);
  assert.equal(new FatalApiError("x").name, "FatalApiError");
});
