// Runs only when PASEO_IT_URL and PASEO_IT_PASSWORD point at a THROWAWAY local daemon
// (e.g. `PASEO_HOME=/tmp/x PASEO_PASSWORD=... PASEO_LISTEN=127.0.0.1:16767 paseo daemon`).
// Never point this at a real server: it only reads, but keep the habit.
import { test } from "node:test";
import assert from "node:assert/strict";
import { FatalApiError, connectSdkApi } from "../../src/scheduler/api.ts";
import { discover } from "../../src/scheduler/discovery.ts";
import { Registry } from "../../src/scheduler/registry.ts";
import { normalizeApiUrl } from "../../src/scheduler/config.ts";

const url = process.env.PASEO_IT_URL;
const password = process.env.PASEO_IT_PASSWORD;
const skip = !url || !password ? "set PASEO_IT_URL and PASEO_IT_PASSWORD (throwaway local daemon) to run" : false;

test("real daemon: connect with password, run discovery, registry stays consistent", { skip }, async () => {
  const api = await connectSdkApi({ url: normalizeApiUrl(url!), password: password! });
  try {
    const reg = new Registry();
    const { snapshots, diff } = await discover(api, reg, { pageSize: 50, includeBackground: true });
    assert.equal(diff.added.length, snapshots.length);
    assert.equal(reg.chats.size, snapshots.length);
    assert.equal((await discover(api, reg, { pageSize: 50, includeBackground: true })).diff.added.length, 0);
  } finally {
    await api.close();
  }
});

test("real daemon: wrong password -> FatalApiError, message does not contain the password", { skip }, async () => {
  await assert.rejects(
    connectSdkApi({ url: normalizeApiUrl(url!), password: "definitely-wrong-pw" }),
    (e: any) => e instanceof FatalApiError && !e.message.includes("definitely-wrong-pw"),
  );
});

test("real daemon: timeline of a nonexistent chat fails with 'Agent not found' (poller removes such chats)", { skip }, async () => {
  const api = await connectSdkApi({ url: normalizeApiUrl(url!), password: password! });
  try {
    await assert.rejects(api.fetchTimeline("00000000-0000-4000-8000-000000000000", { cursor: null, limit: 5 }), /not found/i);
  } finally {
    await api.close();
  }
});
