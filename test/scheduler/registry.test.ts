import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, writeFileSync, readdirSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Registry } from "../../src/scheduler/registry.ts";
import { fixtureChats } from "./helpers.ts";

const { page1, page2 } = fixtureChats();
const all = [...page1, ...page2];

test("reconcile adds new chats and records parent ids from labels", () => {
  const r = new Registry();
  const d = r.reconcile(all, "T1");
  assert.equal(d.added.length, 5);
  assert.equal(r.get("33333333-3333-4333-8333-333333333333")?.parentId, "22222222-2222-4222-8222-222222222222");
  assert.equal(r.get("55555555-5555-4555-8555-555555555555")?.parentId, null);
  assert.equal(r.reconcile(all, "T2").added.length, 0);
});

test("removal needs removeAfterMisses consecutive absences; reappearing resets the counter", () => {
  const r = new Registry({ removeAfterMisses: 2 });
  r.reconcile(all, "T1");
  const gone = all[0].id;
  const without = all.filter((c) => c.id !== gone);
  assert.equal(r.reconcile(without, "T2").removed.length, 0);
  assert.equal(r.get(gone)?.misses, 1);
  r.reconcile(all, "T3"); // came back
  assert.equal(r.get(gone)?.misses, 0);
  r.reconcile(without, "T4");
  const d = r.reconcile(without, "T5");
  assert.deepEqual(d.removed.map((x) => [x.id, x.reason]), [[gone, "destroyed"]]);
  assert.equal(r.get(gone), undefined);
  assert.equal(r.recentlyRemoved.at(-1)?.id, gone);
});

test("archived chats are removed immediately and never registered", () => {
  const r = new Registry({ removeAfterMisses: 5 });
  r.reconcile(all, "T1");
  const archived = { ...all[1], archivedAt: "2026-12-04T01:00:00Z" };
  const d = r.reconcile([all[0], archived, ...all.slice(2)], "T2");
  assert.deepEqual(d.removed.map((x) => x.reason), ["archived"]);
  const r2 = new Registry();
  assert.equal(r2.reconcile([archived], "T").added.length, 0);
});

test("persistence round-trip keeps cursors; corrupt file starts clean and is preserved", () => {
  const dir = mkdtempSync(join(tmpdir(), "reg-"));
  const path = join(dir, "registry.json");
  const r = new Registry({ path });
  r.reconcile(all, "T1");
  r.get(all[0].id)!.cursor = { epoch: "e1", seq: 42 };
  r.save("T1");
  const r2 = Registry.load(path);
  assert.equal(r2.chats.size, 5);
  assert.deepEqual(r2.get(all[0].id)!.cursor, { epoch: "e1", seq: 42 });
  assert.equal((JSON.parse(readFileSync(path, "utf8")) as any).version, 2);
  assert.equal(readdirSync(dir).filter((f) => f.includes(".tmp-")).length, 0); // atomic write left no temp file

  writeFileSync(path, "{not json");
  const r3 = Registry.load(path);
  assert.equal(r3.chats.size, 0);
  assert.ok(readdirSync(dir).some((f) => f.startsWith("registry.json.corrupt-")));
});
