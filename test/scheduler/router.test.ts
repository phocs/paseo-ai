import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createHmac } from "node:crypto";
import { JsonlInbox, LogWakeSink, Router, WebhookWakeSink, classify } from "../../src/scheduler/router.ts";
import type { SchedulerEvent } from "../../src/scheduler/types.ts";

const ev = (over: Partial<SchedulerEvent>): SchedulerEvent => ({
  id: Math.random().toString(36), chatId: "c1", chatTitle: "T", kind: "mention", ts: "t", text: "fyi", reason: "mention", ...over,
});

test("classification table", () => {
  const u = (e: Partial<SchedulerEvent>) => classify(ev(e)).urgency;
  assert.equal(u({ kind: "permission" }), "urgent");
  assert.equal(u({ kind: "error" }), "urgent");
  assert.equal(u({ kind: "finished", reason: "borrowed" }), "urgent");
  assert.equal(u({ kind: "finished", reason: "mention" }), "deferred");
  assert.equal(u({ kind: "mention", text: "Stakeholder: do you approve the plan?" }), "urgent");
  assert.equal(u({ kind: "mention", text: "I am blocked on the IAM role" }), "urgent");
  assert.equal(u({ kind: "mention", text: "agentbot, which env do you want?" }), "urgent");
  assert.equal(u({ kind: "mention", text: "progress: PR #61 merged for the stakeholder" }), "deferred");
  assert.equal(u({ kind: "chat_removed" }), "deferred");
});

function mk() {
  const dir = mkdtempSync(join(tmpdir(), "rt-"));
  const woke: SchedulerEvent[][] = [];
  const wake = { wake: async (e: SchedulerEvent[]) => void woke.push(e) };
  const inbox = new JsonlInbox(join(dir, "inbox.jsonl"));
  return { dir, woke, router: new Router(inbox, wake), inboxPath: inbox.path };
}

test("router: urgent -> one batched wake + inbox; deferred -> inbox only; duplicates dropped", async () => {
  const { woke, router, inboxPath } = mk();
  const a = ev({ id: "a", kind: "permission" });
  const b = ev({ id: "b", kind: "error" });
  const c = ev({ id: "c", text: "fyi" });
  const r = await router.route([a, b, c, a]);
  assert.equal(r.urgent.length, 2);
  assert.equal(r.deferred.length, 1);
  assert.equal(woke.length, 1);
  assert.equal(woke[0].length, 2);
  const lines = readFileSync(inboxPath, "utf8").trim().split("\n").map((l) => JSON.parse(l));
  assert.deepEqual(lines.map((l) => [l.id, l.urgency]), [["a", "urgent"], ["b", "urgent"], ["c", "deferred"]]);
});

test("router: failed wake keeps events in the inbox and retries them on the next call", async () => {
  const dir = mkdtempSync(join(tmpdir(), "rt-"));
  let fail = true;
  const sent: SchedulerEvent[][] = [];
  const wake = { wake: async (e: SchedulerEvent[]) => { if (fail) throw new Error("down"); sent.push(e); } };
  const router = new Router(new JsonlInbox(join(dir, "i.jsonl")), wake);
  const r1 = await router.route([ev({ id: "x", kind: "error" })]);
  assert.equal(r1.wakeError, "down");
  fail = false;
  const r2 = await router.route([]);
  assert.equal(r2.wakeError, null);
  assert.deepEqual(sent[0].map((e) => e.id), ["x"]);
});

test("webhook sink: POST JSON with bearer + HMAC; retries 5xx; no secret/url in thrown errors", async () => {
  const calls: { url: string; init: any }[] = [];
  let n = 0;
  const fetchImpl = (async (url: string, init: any) => {
    calls.push({ url, init });
    return { ok: ++n >= 2, status: n >= 2 ? 200 : 503 };
  }) as any;
  const sink = new WebhookWakeSink({ url: "https://hooks.example/TOKEN", secret: "s3cr3t", auth: "bearer", fetchImpl, retryDelayMs: 1 });
  await sink.wake([ev({ kind: "error", text: "boom" })]);
  assert.equal(calls.length, 2);
  const { init } = calls[1];
  assert.equal(init.method, "POST");
  assert.equal(init.headers.authorization, "Bearer s3cr3t");
  assert.equal(init.headers["x-scheduler-signature"], `sha256=${createHmac("sha256", "s3cr3t").update(init.body).digest("hex")}`);
  assert.equal(JSON.parse(init.body).source, "paseo-scheduler");

  const bad = new WebhookWakeSink({ url: "https://hooks.example/TOKEN", secret: "s3cr3t", auth: "hmac", fetchImpl: (async () => ({ ok: false, status: 403 })) as any, retryDelayMs: 1 });
  await assert.rejects(bad.wake([ev({})]), (e: Error) => !/TOKEN|s3cr3t/.test(e.message) && /403/.test(e.message));
});

test("webhook auth=hmac does not send the secret as a bearer; auth=none sends nothing", async () => {
  let headers: any;
  const fetchImpl = (async (_u: string, init: any) => { headers = init.headers; return { ok: true, status: 200 }; }) as any;
  await new WebhookWakeSink({ url: "https://h/x", secret: "k", auth: "hmac", fetchImpl }).wake([ev({})]);
  assert.equal(headers.authorization, undefined);
  assert.ok(headers["x-scheduler-signature"]);
  await new WebhookWakeSink({ url: "https://h/x", secret: "k", auth: "none", fetchImpl }).wake([ev({})]);
  assert.equal(headers.authorization, undefined);
  assert.equal(headers["x-scheduler-signature"], undefined);
});

test("log fallback sink writes would-wake records", async () => {
  const dir = mkdtempSync(join(tmpdir(), "rt-"));
  const s = new LogWakeSink(join(dir, "w.jsonl"));
  await s.wake([ev({ id: "q", kind: "permission" })]);
  assert.equal(JSON.parse(readFileSync(s.path, "utf8")).events[0].id, "q");
});
