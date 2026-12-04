import { test } from "node:test";
import assert from "node:assert/strict";
import { connectSdkApi } from "../../src/scheduler/api.ts";
import { TimeoutError } from "../../src/scheduler/timeouts.ts";

test("connectSdkApi: hanging connect is aborted (handshake timeout) and the client is closed, never reused", async () => {
  let closed = 0;
  const factory = () => ({
    connect: () => new Promise(() => {}),
    close: async () => { closed++; },
    agents: {},
  });
  await assert.rejects(
    connectSdkApi({ url: "ws://127.0.0.1:9/ws", password: "secret-pw", connectTimeoutMs: 40, rpcTimeoutMs: 40, clientFactory: factory as any }),
    (e: any) => e instanceof TimeoutError && e.stage === "handshake" && !String(e.message).includes("secret-pw"),
  );
  assert.equal(closed, 1);
});

test("connectSdkApi: auth failures are FatalApiError and do not include the password", async () => {
  const factory = () => ({
    connect: () => Promise.reject(Object.assign(new Error("Incorrect password secret-pw"), { name: "DaemonAuthenticationError" })),
    close: async () => {},
    agents: {},
  });
  await assert.rejects(
    connectSdkApi({ url: "ws://127.0.0.1:9/ws", password: "secret-pw", connectTimeoutMs: 100, clientFactory: factory as any }),
    (e: any) => e.name === "FatalApiError" && /auth:/.test(e.message) && !e.message.includes("secret-pw"),
  );
});
