import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { spawn } from "node:child_process";
import { DurableQueue } from "../../src/client/durable-queue.ts";
import type { ChatEvent } from "../../src/client/events.ts";

const cli = join(process.cwd(), "bin/paseo-ai.ts");
const ev = (seq: number, text: string): ChatEvent => ({
  kind: "timeline", chatId: "cccccccccccccccccccccccccccccccccccc", seq, epoch: "e",
  itemType: "assistant_message", item: { text }, actionable: true,
});

function run(args: string[], env: NodeJS.ProcessEnv): Promise<{ code: number; out: string; err: string }> {
  return new Promise((resolve) => {
    const p = spawn("node", [cli, ...args], { env: { ...process.env, ...env }, timeout: 10_000 });
    let out = "", err = "";
    p.stdout.on("data", (b) => { out += b; });
    p.stderr.on("data", (b) => { err += b; });
    p.on("close", (code) => resolve({ code: code ?? 1, out, err }));
  });
}

test("queue peek/drain/stats CLI: peek does not advance, drain does", async () => {
  const d = mkdtempSync(join(tmpdir(), "cli-q-"));
  const q = new DurableQueue(d);
  q.append(ev(1, "alpha"));
  q.append(ev(2, "beta"));
  const env = { PASEO_STATE_DIR: d };
  const stats = await run(["queue", "stats"], env);
  assert.equal(stats.code, 0);
  const st = JSON.parse(stats.out);
  assert.equal(st.total, 2);
  assert.equal(st.pending, 2);
  const peek = await run(["queue", "peek"], env);
  assert.equal(peek.code, 0);
  assert.equal(peek.out.trim().split("\n").length, 2);
  const peek2 = await run(["queue", "peek"], env);
  assert.equal(peek2.out, peek.out, "peek is idempotent");
  const drain = await run(["queue", "drain"], env);
  assert.equal(drain.code, 0);
  assert.ok(drain.out.includes("alpha") && drain.out.includes("beta"));
  const empty = await run(["queue", "drain"], env);
  assert.equal(empty.out.trim(), "");
  const stats2 = await run(["queue", "stats"], env);
  assert.equal(JSON.parse(stats2.out).pending, 0);
  const since = await run(["queue", "peek", "--since", "0"], env);
  // cursor already advanced; peek without since uses stored cursor
  assert.equal(since.out.trim().split("\n").filter(Boolean).length, 2);
  rmSync(d, { recursive: true, force: true });
});
