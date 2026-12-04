import { test } from "node:test";
import assert from "node:assert/strict";
import { inspect } from "node:util";
import { configFromEnv, makeConfig, normalizeUrl } from "../../src/client/config.ts";
import { PaseoStageError, toStageError, redact } from "../../src/client/errors.ts";
import { withTimeout } from "../../src/client/timeouts.ts";

test("normalizeUrl handles the accepted forms", () => {
  assert.equal(normalizeUrl("https://paz.example.dev").wsUrl, "wss://paz.example.dev/ws");
  assert.equal(normalizeUrl("https://paz.example.dev").httpUrl, "https://paz.example.dev");
  assert.equal(normalizeUrl("paz.example.dev").wsUrl, "wss://paz.example.dev/ws");
  assert.equal(normalizeUrl("127.0.0.1:16767").wsUrl, "ws://127.0.0.1:16767/ws");
  assert.equal(normalizeUrl("ws://127.0.0.1:6767/ws").httpUrl, "http://127.0.0.1:6767");
  assert.equal(normalizeUrl("http://h:1/").port, 1);
  assert.throws(() => normalizeUrl("ftp://x"), PaseoStageError);
  assert.throws(() => normalizeUrl("https://u:p@x"), /credentials/);
});

test("password never appears in JSON, inspect, or enumerable keys", () => {
  const c = makeConfig({ url: "http://127.0.0.1:1", password: "s3cr3t-pw" });
  assert.equal(c.password(), "s3cr3t-pw");
  assert.ok(!JSON.stringify(c).includes("s3cr3t-pw"));
  assert.ok(!inspect(c).includes("s3cr3t-pw"));
  assert.ok(!Object.values(c).some((v) => v === "s3cr3t-pw"));
});

test("configFromEnv requires PASEO_API_URL", () => {
  assert.throws(() => configFromEnv({}), (e: any) => e.stage === "config" && e.retryable === false);
  assert.equal(configFromEnv({ PASEO_API_URL: "localhost:9" }).hasPassword, false);
});

test("toStageError classifies auth and redacts", () => {
  const e = toStageError("connect", Object.assign(new Error("Incorrect password for pw123"), { name: "DaemonAuthenticationError" }), ["pw123"]);
  assert.equal(e.stage, "auth");
  assert.equal(e.retryable, false);
  assert.ok(!e.message.includes("pw123"));
  assert.equal(redact("a-pw123-b", ["pw123"]), "a-***-b");
});

test("withTimeout rejects with a stage-labelled timeout and runs onTimeout", async () => {
  let torn = false;
  await assert.rejects(withTimeout("tls", 20, new Promise(() => {}), { onTimeout: () => (torn = true) }), (e: any) => e.stage === "tls" && /timed out after 20 ms/.test(e.message));
  assert.ok(torn);
  assert.equal(await withTimeout("request", 50, Promise.resolve(7)), 7);
});
