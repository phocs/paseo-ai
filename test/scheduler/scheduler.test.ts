import { test } from "node:test";
import assert from "node:assert/strict";
import { existsSync, mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { FatalApiError } from "../../src/scheduler/api.ts";
import { loadConfig } from "../../src/scheduler/config.ts";
import { Scheduler, paths } from "../../src/scheduler/scheduler.ts";
import { FakeApi, GA, fixtureChats, page, row } from "./helpers.ts";

const { page1, page2 } = fixtureChats();
const all = [...page1, ...page2];

function cfg(dir: string, extra: Record<string, string> = {}) {
  return loadConfig({ repoRoot: dir, envFile: "/nonexistent", env: { PASEO_API_URL: "h:1", PASEO_API_PASSWORD: "pw-secret-1", SCHEDULER_STATE_DIR: dir, ...extra } });
}

test("end to end tick: discovery -> poll -> route; restart does not re-deliver", async () => {
  const dir = mkdtempSync(join(tmpdir(), "sch-"));
  const api = new FakeApi();
  api.setPages(page1, page2);
  const s1 = new Scheduler(cfg(dir), api);
  const CHILD = "33333333-3333-4333-8333-333333333333";
  s1.leases.borrow(CHILD, { reason: "follow the checker" }); // only borrowed chats are read
  s1.leases.activate(CHILD, { reason: "start notifications", now: "1970-01-01T00:00:00.000Z" }); // only activated ones are routed
  const t1 = await s1.tick();
  assert.equal(t1.events.length, 0);
  assert.equal(s1.registry.chats.size, 5);

  // the borrowed chat asks me a blocking question
  const bump = (list: typeof all) => list.map((c) => (c.id === CHILD ? { ...c, updatedAt: "2026-12-04T09:00:00Z" } : c));
  api.setPages(bump(page1), page2);
  api.timelines.set(CHILD, () => page([row("assistant_message", "Stakeholder, do you approve the apply?", 40)], 40));
  const t2 = await s1.tick();
  assert.equal(t2.urgent, 1);
  s1.writeStatus();
  assert.equal(JSON.parse(readFileSync(paths(dir).status, "utf8")).counters.urgent, 1);
  // no webhook configured -> log fallback was used
  assert.ok(existsSync(paths(dir).wakeLog));

  // "restart": new Scheduler over same state dir; same server data => no events
  const s2 = new Scheduler(cfg(dir), api);
  assert.equal(s2.registry.chats.size, 5);
  const t3 = await s2.tick();
  assert.equal(t3.events.length, 0);
});

test("a borrowed chat: finished turns are urgent; its removal is reported and the lease released", async () => {
  const dir = mkdtempSync(join(tmpdir(), "sch-"));
  const api = new FakeApi();
  api.setPages(page1, page2);
  const s = new Scheduler(cfg(dir, { SCHEDULER_REMOVE_AFTER_MISSES: "1" }), api);
  const E02 = "55555555-5555-4555-8555-555555555555";
  s.leases.borrow(E02, { reason: "test" });
  s.leases.activate(E02, { reason: "test", now: "1970-01-01T00:00:00.000Z" });
  await s.tick();
  api.setPages(page1.concat(page2.map((c) => (c.id === E02 ? { ...c, attentionTimestamp: "2026-12-04T10:00:00Z", updatedAt: "U2" } : c))));
  const t = await s.tick();
  assert.deepEqual(t.events.map((e) => [e.kind, e.reason]), [["finished", "borrowed"]]);
  assert.equal(t.urgent, 1);
  api.setPages(page1); // E02 destroyed
  const t2 = await s.tick();
  assert.deepEqual(t2.events.map((e) => e.kind), ["chat_removed"]);
  assert.equal(t2.deferred, 1);
  assert.equal(s.leases.get(E02)?.borrowedBy, null);
  assert.equal(s.leases.get(E02)?.releaseCause, "chat-removed");
});

test("run(): auth failure exits with code 2 and status 'fatal' (supervisor must not restart)", async () => {
  const dir = mkdtempSync(join(tmpdir(), "sch-"));
  const api: any = { listChatsPage: async () => { throw new FatalApiError("authentication failed: Incorrect password"); }, close: async () => {} };
  const s = new Scheduler(cfg(dir), api);
  assert.equal(await s.run(), 2);
  const st = JSON.parse(readFileSync(paths(dir).status, "utf8"));
  assert.equal(st.state, "fatal");
  assert.ok(!JSON.stringify(st).includes("pw-secret-1"));
});

test("transient failure -> backoff state, then recovery on the next tick", async () => {
  const dir = mkdtempSync(join(tmpdir(), "sch-"));
  const api = new FakeApi();
  api.setPages(page1, page2);
  api.failListAtCall = 1;
  const s = new Scheduler(cfg(dir, { SCHEDULER_POLL_INTERVAL_MS: "10" }), api);
  const run = s.run();
  await new Promise((r) => setTimeout(r, 300));
  s.stop();
  assert.equal(await run, 0);
  assert.ok(s.status.tick >= 1);
  assert.equal(s.status.chats, 5);
});
