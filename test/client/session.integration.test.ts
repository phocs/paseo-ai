// Runs against a THROWAWAY local daemon (127.0.0.1, random port, temp home, fake providers) started
// by test/client/support. Never a real server.
import { after, before, test } from "node:test";
import assert from "node:assert/strict";
import net from "node:net";
import { makeConfig } from "../../src/client/config.ts";
import { PaseoSession, SessionClosedError } from "../../src/client/session.ts";
import type { ChatEvent } from "../../src/client/events.ts";
import { LeaseBook } from "../../src/core/leases.ts";
import { SessionWatchdog } from "../../src/client/watchdog.ts";
import { startThrowawayDaemon, type ThrowawayDaemon } from "./support/throwaway-daemon.ts";

let d: ThrowawayDaemon;
const logs: string[] = [];
const open = (o: Partial<Parameters<typeof PaseoSession.open>[0]> = {}) =>
  PaseoSession.open({ config: makeConfig({ url: d.url, password: d.password }), log: (e) => logs.push(JSON.stringify(e)), ...o });

before(async () => { d = await startThrowawayDaemon(); });
after(async () => { await d?.stop(); });

const waitFor = async (pred: () => boolean, ms = 5000) => {
  const t0 = Date.now();
  while (!pred()) { if (Date.now() - t0 > ms) throw new Error("waitFor timeout"); await new Promise((r) => setTimeout(r, 20)); }
};

test("connect + auth + read-only listing; close releases and detaches", async () => {
  const s = await open();
  assert.equal(s.isOpen, true);
  assert.deepEqual(await s.listChats(), []);
  assert.ok(Array.isArray(await s.listWorkspaces()));
  assert.ok((await s.listProviders()).some((p) => p.available));
  assert.ok((await s.listHosts()).self?.serverId);
  await s.close();
  assert.equal(s.isOpen, false);
  assert.equal(s.closeReason, "closed");
  await assert.rejects(s.listChats(), SessionClosedError);
});

test("wrong password: auth-stage error, not retryable, password never in message or logs", async () => {
  await assert.rejects(
    PaseoSession.open({ config: makeConfig({ url: d.url, password: "wrong-pw-xyz" }), log: (e) => logs.push(JSON.stringify(e)) }),
    (e: any) => e.stage === "auth" && e.retryable === false && !e.message.includes("wrong-pw-xyz"),
  );
  assert.ok(!logs.join("\n").includes(d.password) && !logs.join("\n").includes("wrong-pw-xyz"));
});

test("refused port fails fast with a stage label (tcp via probe), no hang", async () => {
  const t0 = Date.now();
  await assert.rejects(PaseoSession.open({ config: makeConfig({ url: "http://127.0.0.1:1", password: "x" }) }), (e: any) => e.stage === "tcp" && !!e.diagnosis);
  assert.ok(Date.now() - t0 < 5000);
});

test("server that accepts TCP but never answers the upgrade: bounded by the connect timeout", async () => {
  const silent = net.createServer((sock) => { sock.on("error", () => {}); }).listen(0, "127.0.0.1");
  await new Promise((r) => silent.once("listening", r));
  const port = (silent.address() as any).port;
  const t0 = Date.now();
  await assert.rejects(
    PaseoSession.open({ config: makeConfig({ url: `http://127.0.0.1:${port}`, password: "x" }), timeouts: { connect: 800, http: 500 } }),
    (e: any) => ["connect", "http"].includes(e.stage),
  );
  assert.ok(Date.now() - t0 < 4000, `took ${Date.now() - t0}ms`);
  silent.close();
});

test("leases gate transcripts, subscriptions and writes; read-only session refuses writes", async () => {
  const w = await open({ allowWrites: true });
  const chat = await w.createAgent({ provider: "claude/sonnet", modeId: "bypassPermissions", cwd: process.cwd(), title: "it-agent", reason: "integration test" });
  assert.equal(chat.owner, "user");
  assert.equal(chat.inUseByAgent, true);
  await w.close();
  assert.equal(w.leases.isBorrowed(chat.id), false, "close releases leases taken in the session");

  const r = await open(); // read-only
  const listed = await r.listChats();
  assert.ok(listed.some((c) => c.id === chat.id && c.owner === "user" && !c.inUseByAgent));
  await assert.rejects(r.timeline(chat.id), (e: any) => e.stage === "write-guard" && e.code === "NOT_BORROWED");
  assert.throws(() => r.subscribe(chat.id, () => {}), (e: any) => e.code === "NOT_BORROWED");
  await r.borrow(chat.id, "read its transcript");
  const tl = await r.timeline(chat.id);
  assert.ok(Array.isArray(tl.events));
  await assert.rejects(r.sendMessage(chat.id, "hi"), (e: any) => e.code === "READ_ONLY");
  await r.release(chat.id);
  await assert.rejects(r.timeline(chat.id), (e: any) => e.code === "NOT_BORROWED");
  await r.close();
});

test("event subscription over WebSocket: live timeline + turn events, cursor resume across sessions", async () => {
  const s = await open({ allowWrites: true });
  const chat = await s.createAgent({ provider: "claude/sonnet", modeId: "bypassPermissions", cwd: process.cwd(), title: "it-events", reason: "events test" });
  const evs: ChatEvent[] = [];
  const sub = s.subscribe(chat.id, (e) => evs.push(e));
  await sub.ready;
  await s.sendMessage(chat.id, "hello there");
  await waitFor(() => evs.some((e) => e.kind === "turn" && e.phase === "completed"));
  const texts = evs.filter((e) => e.kind === "timeline").map((e: any) => e.item?.text);
  assert.ok(texts.includes("hello there"), "user message streamed");
  assert.ok(evs.some((e) => e.kind === "turn" && e.phase === "started"));
  const cursorAfterFirst = sub.cursor();
  assert.ok(cursorAfterFirst && cursorAfterFirst.seq >= 2);
  // second turn while we are NOT subscribed
  await sub.close();
  await s.sendMessage(chat.id, "second turn");
  await new Promise((r) => setTimeout(r, 300));
  // resume from the stored cursor: missed rows are replayed, nothing older is repeated
  const evs2: ChatEvent[] = [];
  const sub2 = s.subscribe(chat.id, (e) => evs2.push(e), { cursor: cursorAfterFirst });
  await sub2.ready;
  const replayed = evs2.filter((e) => e.kind === "timeline") as any[];
  assert.ok(replayed.length >= 1 && replayed.every((e) => e.replayed && e.seq > cursorAfterFirst!.seq));
  assert.ok(replayed.some((e) => e.item?.text === "second turn"));
  await s.close();
  assert.equal(s.isOpen, false);
});

test("idle window auto-detaches and releases leases", async () => {
  const leases = new LeaseBook(null);
  const s = await open({ idleMs: 300, leases });
  await s.borrow("00000000-0000-4000-8000-000000000001", "idle test", { contextWindow: 0 });
  await waitFor(() => !s.isOpen, 3000);
  assert.equal(s.closeReason, "idle");
  assert.equal(leases.borrowedIds().size, 0);
  assert.equal(leases.get("00000000-0000-4000-8000-000000000001")?.releaseCause, "idle");
});

test("max window auto-detaches even when busy", async () => {
  const s = await open({ maxMs: 400, idleMs: 0 });
  const t = setInterval(() => { void s.listChats().catch(() => {}); }, 50);
  await waitFor(() => !s.isOpen, 3000);
  clearInterval(t);
  assert.equal(s.closeReason, "max-window");
});

test("socket drop: SDK reconnects with backoff, subscription restored, missed rows replayed once", async () => {
  // TCP proxy we can cut to simulate a dropped WebSocket.
  const conns = new Set<net.Socket>();
  const proxy = net.createServer((c) => {
    const up = net.connect(d.port, "127.0.0.1");
    conns.add(c); conns.add(up);
    c.pipe(up); up.pipe(c);
    const kill = () => { c.destroy(); up.destroy(); conns.delete(c); conns.delete(up); };
    c.on("error", kill); up.on("error", kill); c.on("close", kill); up.on("close", kill);
  }).listen(0, "127.0.0.1");
  await new Promise((r) => proxy.once("listening", r));
  const pport = (proxy.address() as any).port;
  const writer = await open({ allowWrites: true }); // direct connection, used to make progress while the proxy is down
  const chat = await writer.createAgent({ provider: "claude/sonnet", modeId: "bypassPermissions", cwd: process.cwd(), title: "it-reconnect", reason: "reconnect test" });
  const s = await PaseoSession.open({ config: makeConfig({ url: `http://127.0.0.1:${pport}`, password: d.password }), reconnect: { baseDelayMs: 100, maxDelayMs: 300 } });
  await s.borrow(chat.id, "follow");
  const evs: ChatEvent[] = [];
  const sub = s.subscribe(chat.id, (e) => evs.push(e));
  await sub.ready;
  // cut the link and refuse new connections briefly
  proxy.close();
  for (const c of conns) c.destroy();
  await writer.sendMessage(chat.id, "while you were away");
  await new Promise((r) => setTimeout(r, 300));
  const proxy2 = net.createServer((c) => { const up = net.connect(d.port, "127.0.0.1"); c.pipe(up); up.pipe(c); c.on("error", () => up.destroy()); up.on("error", () => c.destroy()); }).listen(pport, "127.0.0.1");
  try {
    await waitFor(() => evs.some((e) => e.kind === "restored"), 8000);
    await waitFor(() => evs.some((e: any) => e.kind === "timeline" && e.item?.text === "while you were away"), 5000).catch(async (err) => {
      console.error("DEBUG evs", JSON.stringify(evs.map((e: any) => [e.kind, e.seq, e.itemType])), "cursor", JSON.stringify(sub.cursor()));
      throw err;
    });
    const seqs = evs.filter((e) => e.kind === "timeline").map((e: any) => e.seq);
    assert.equal(new Set(seqs).size, seqs.length, "no duplicate rows");
    assert.equal(s.isOpen, true);
  } finally {
    await s.close();
    await writer.close();
    proxy2.close();
  }
});

const textOf = (e: any) => e.item?.text;

test("activation model: borrow returns context only; nothing actionable before activate(); actionable after; re-borrow resets", async () => {
  const writer = await open({ allowWrites: true });
  const chat = await writer.createAgent({ provider: "claude/sonnet", modeId: "bypassPermissions", cwd: process.cwd(), title: "it-activation", reason: "activation test" });
  await writer.sendMessage(chat.id, "early message");
  await new Promise((r) => setTimeout(r, 400));

  const s = await open({ leases: new LeaseBook(null) });
  const { lease, context } = await s.borrow(chat.id, "look at it", { contextWindow: 5 });
  assert.ok(context.length >= 1 && context.length <= 5);
  assert.ok(context.some((e) => textOf(e) === "early message"), "recent history returned as context");
  assert.ok(context.every((e) => e.context === true && e.actionable === false), "context is never actionable");
  assert.equal(lease.activatedAt, null);
  assert.equal(lease.contextWindow, 5);
  const tl = await s.timeline(chat.id);
  assert.ok(tl.events.every((e) => e.actionable === false), "prior history never actionable");

  const evs: ChatEvent[] = [];
  const sub = s.subscribe(chat.id, (e) => evs.push(e));
  await sub.ready;
  assert.ok(!evs.some((e: any) => e.kind === "timeline" && textOf(e) === "early message"), "no history replay on subscribe");
  await writer.sendMessage(chat.id, "before activation");
  await waitFor(() => evs.some((e) => textOf(e) === "before activation"));
  assert.equal(evs.find((e) => textOf(e) === "before activation")!.actionable, false, "buffered/visible but not actionable before activate()");

  const act = await s.activate(chat.id, { reason: "agent starts working" });
  assert.ok(act.activatedAt && act.activationCursor);
  await writer.sendMessage(chat.id, "after activation");
  await waitFor(() => evs.some((e) => textOf(e) === "after activation"));
  assert.equal(evs.find((e) => textOf(e) === "after activation")!.actionable, true, "actionable after activate()");

  // re-borrow resets activation; opt-in mention trigger auto-activates
  await sub.close();
  await s.release(chat.id);
  const again = await s.borrow(chat.id, "second look", { contextWindow: 3, autoActivate: { onMention: true } });
  assert.equal(again.lease.activatedAt, null, "re-borrow resets activation");
  assert.ok(again.context.every((e) => !e.actionable));
  const evs2: ChatEvent[] = [];
  const sub2 = s.subscribe(chat.id, (e) => evs2.push(e));
  await sub2.ready;
  await writer.sendMessage(chat.id, "small talk");
  await waitFor(() => evs2.some((e) => textOf(e) === "small talk"));
  assert.equal(evs2.find((e) => textOf(e) === "small talk")!.actionable, false);
  await writer.sendMessage(chat.id, "paseo-agent, can you take this?");
  await waitFor(() => evs2.some((e) => textOf(e) === "paseo-agent, can you take this?"));
  assert.equal(evs2.find((e) => textOf(e) === "paseo-agent, can you take this?")!.actionable, true, "mention auto-activates");
  assert.ok(s.leases.get(chat.id)?.activatedAt);
  await s.close();
  await writer.close();
});

test("activation model: opt-in auto-activation on the finish of a prompt sent in this session", async () => {
  const writer = await open({ allowWrites: true });
  const chat = await writer.createAgent({ provider: "claude/sonnet", modeId: "bypassPermissions", cwd: process.cwd(), title: "it-own-prompt", reason: "own prompt test" });
  await writer.close();
  const s = await open({ allowWrites: true, leases: new LeaseBook(null) });
  await s.borrow(chat.id, "assign work", { contextWindow: 0, autoActivate: { onOwnPromptFinish: true } });
  const evs: ChatEvent[] = [];
  const sub = s.subscribe(chat.id, (e) => evs.push(e));
  await sub.ready;
  await s.sendMessage(chat.id, "do the thing");
  await waitFor(() => evs.some((e) => e.kind === "turn" && e.phase === "completed"));
  const fin = evs.find((e) => e.kind === "turn" && e.phase === "completed")!;
  assert.equal(fin.actionable, true, "finish of my own prompt is actionable");
  assert.equal(s.leases.get(chat.id)?.activationReason, "auto: finish of a prompt I sent");
  await s.close();
});


test("assistant reply to a prompt sent by another client is captured as actionable", async () => {
  const writer = await open({ allowWrites: true });
  const chat = await writer.createAgent({ provider: "claude/sonnet", modeId: "bypassPermissions", cwd: process.cwd(), title: "it-other-client", reason: "other-client test" });
  const monitor = await open({ leases: new LeaseBook(null) });
  const { context } = await monitor.borrow(chat.id, "watch", { contextWindow: 5 });
  assert.ok(context.every((e) => e.actionable === false));
  await monitor.activate(chat.id, { reason: "from now" });
  const evs: ChatEvent[] = [];
  const sub = monitor.subscribe(chat.id, (e) => evs.push(e));
  await sub.ready;
  // Prompt is sent by a *different* session (not the monitor).
  await writer.sendMessage(chat.id, "please confirm you received this");
  await waitFor(() => evs.some((e) => e.kind === "turn" && e.phase === "completed"));
  const user = evs.filter((e: any) => e.kind === "timeline" && textOf(e) === "please confirm you received this");
  assert.ok(user.length >= 1, "user prompt from the other client must be captured");
  assert.ok(user.every((e) => e.actionable === true), "other-client prompt is actionable after activate()");
  const assistant = evs.filter((e: any) => e.kind === "timeline" && e.itemType && e.itemType !== "user_message" && e.seq > (user[0] as any).seq);
  // The throwaway daemon's fake provider should emit an assistant item; if it only emits a turn, that turn must be actionable.
  const turnDone = evs.filter((e) => e.kind === "turn" && e.phase === "completed");
  assert.ok(turnDone.length >= 1 && turnDone.every((e) => e.actionable === true), "completed turn is actionable");
  if (assistant.length > 0) {
    assert.ok(assistant.some((e) => e.actionable === true), "assistant reply must be actionable");
  }
  await monitor.close();
  await writer.close();
});

test("reply arriving during a reconnect gap is backfilled from the last cursor as actionable", async () => {
  const writer = await open({ allowWrites: true });
  const chat = await writer.createAgent({ provider: "claude/sonnet", modeId: "bypassPermissions", cwd: process.cwd(), title: "it-gap-backfill", reason: "gap test" });
  const monitor = await open({ leases: new LeaseBook(null) });
  await monitor.borrow(chat.id, "watch", { contextWindow: 0 });
  await monitor.activate(chat.id, { reason: "from now" });
  const evs: ChatEvent[] = [];
  const sub = monitor.subscribe(chat.id, (e) => evs.push(e));
  await sub.ready;
  const cursor = sub.cursor();
  assert.ok(cursor);
  await sub.close();
  // While the monitor is unsubscribed (reconnect gap), another client sends a prompt and gets a reply.
  await writer.sendMessage(chat.id, "gap message — please reply");
  await new Promise((r) => setTimeout(r, 400));
  const evs2: ChatEvent[] = [];
  const sub2 = monitor.subscribe(chat.id, (e) => evs2.push(e), { cursor });
  await sub2.ready;
  await waitFor(() => evs2.some((e) => e.kind === "timeline" && (e as any).item?.text === "gap message — please reply") || evs2.some((e) => e.kind === "turn" && e.phase === "completed"));
  const replayed = evs2.filter((e) => e.kind === "timeline") as any[];
  assert.ok(replayed.length >= 1 && replayed.every((e) => e.seq > cursor!.seq), "only items after the last cursor are backfilled");
  assert.ok(replayed.some((e) => e.item?.text === "gap message — please reply"));
  assert.ok(replayed.every((e) => e.actionable === true), "backfilled items after activation are actionable (not treated as history)");
  const assistant = replayed.filter((e) => e.itemType && e.itemType !== "user_message" && e.seq > replayed.find((x) => x.item?.text === "gap message — please reply")!.seq);
  if (assistant.length > 0) assert.ok(assistant.every((e) => e.actionable === true), "backfilled assistant reply is actionable");
  await monitor.close();
  await writer.close();
});


test("watchdog reconnect after a socket drop backfills the other-client reply as actionable", async () => {
  const writer = await open({ allowWrites: true });
  const chat = await writer.createAgent({ provider: "claude/sonnet", modeId: "bypassPermissions", cwd: process.cwd(), title: "it-wd-drop", reason: "watchdog drop test" });
  const leases = new LeaseBook(null);
  const logs: Record<string, unknown>[] = [];
  let gapDone!: () => void;
  const gap = new Promise<void>((r) => { gapDone = r; });
  const wd = new SessionWatchdog({
    open: () => open({ leases, idleMs: 0, maxMs: 0, reconnect: { enabled: false, giveUpAfterMs: 0 } }),
    staleMs: 30_000,
    attemptTimeoutMs: 15_000,
    pingIntervalMs: 5_000,
    logFile: null,
    log: (e) => logs.push(e),
    backoff: { baseMs: 100, maxMs: 1_000, random: () => 0 },
    onGap: async () => {
      await writer.sendMessage(chat.id, "sent during watchdog gap");
      await new Promise((r) => setTimeout(r, 300));
      gapDone();
    },
  });
  const session = await wd.start();
  await session.borrow(chat.id, "watch", { contextWindow: 0 });
  const act = await session.activate(chat.id, { reason: "from now" });
  const evs: ChatEvent[] = [];
  const sub = wd.follow(chat.id, (e) => evs.push(e), { cursor: act.activationCursor });
  if (sub) await sub.ready;
  assert.ok(act.activationCursor, "activate() must record a resume cursor");
  await wd.forceReconnect("test-socket-kill");
  await gap;
  await waitFor(() => logs.some((e) => e.event === "reconnect" && e.result === "ok" && e.cause !== "start"), 8000);
  await waitFor(() => evs.some((e: any) => e.kind === "timeline" && textOf(e) === "sent during watchdog gap"), 8000);
  const hit = evs.filter((e: any) => e.kind === "timeline" && textOf(e) === "sent during watchdog gap");
  assert.equal(hit.length, 1);
  assert.equal(hit[0].actionable, true, "gap backfill is actionable, not history replay");
  await wd.stop();
  await writer.close();
});

test("liveness probe ping() succeeds even though the SDK client wrapper has no .ping", async () => {
  const s = await open();
  assert.equal(typeof (s.sdk as any).ping, "undefined");
  const r = await s.ping(5_000);
  assert.ok(r.rttMs >= 0 && r.rttMs < 5_000);
  await s.close();
});
