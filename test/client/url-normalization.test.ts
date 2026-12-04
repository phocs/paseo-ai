import { test } from "node:test";
import assert from "node:assert/strict";
import { configFromEnv, makeConfig } from "../../src/client/config.ts";
import { PaseoSession } from "../../src/client/session.ts";
import { connectSdkApi } from "../../src/scheduler/api.ts";
import { normalizeApiUrl } from "../../src/scheduler/config.ts";

const cases: [string, string][] = [
  ["https://paseo.example.com", "wss://paseo.example.com/ws"],
  ["https://paseo.example.com/", "wss://paseo.example.com/ws"],
  ["http://127.0.0.1:6767", "ws://127.0.0.1:6767/ws"],
  ["wss://paseo.example.com/ws", "wss://paseo.example.com/ws"],
  ["https://paseo.example.com:8443/base", "wss://paseo.example.com:8443/base/ws"],
];

test("client config: https -> wss://host/ws, http -> ws://host/ws", () => {
  for (const [input, want] of cases) assert.equal(makeConfig({ url: input }).wsUrl, want, input);
  assert.equal(configFromEnv({ PASEO_API_URL: "https://paseo.example.com" }).wsUrl, "wss://paseo.example.com/ws");
});

test("scheduler normalizeApiUrl: https -> wss://host/ws, http -> ws://host/ws", () => {
  for (const [input, want] of cases) assert.equal(normalizeApiUrl(input), want, input);
});

/** Fake SDK that records the URL it was given and refuses to connect. */
function recordingFactory(seen: string[]) {
  return (cfg: any) => {
    seen.push(cfg.url);
    return {
      connect: async () => { throw new Error("Transport closed (code 1006)"); },
      close: async () => {},
      getConnectionState: () => ({ status: "disconnected", reason: "test" }),
    } as any;
  };
}

test("PaseoSession.open hands the SDK a wss:// URL when PASEO_API_URL is https://", async () => {
  const seen: string[] = [];
  await assert.rejects(PaseoSession.open({ config: configFromEnv({ PASEO_API_URL: "https://paseo.example.com", PASEO_API_PASSWORD: "x" }), createClient: recordingFactory(seen) as any, diagnoseOnFailure: false }));
  assert.deepEqual(seen, ["wss://paseo.example.com/ws"]);
});

test("scheduler connectSdkApi normalizes a raw https:// URL before connecting", async () => {
  const seen: string[] = [];
  await assert.rejects(connectSdkApi({ url: "https://paseo.example.com", password: "x", connectTimeoutMs: 1000, clientFactory: recordingFactory(seen) as any } as any));
  assert.deepEqual(seen, ["wss://paseo.example.com/ws"]);
});
