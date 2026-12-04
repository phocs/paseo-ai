import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, writeFileSync, chmodSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describeConfig, loadConfig, normalizeApiUrl, parseEnvFile, redact } from "../../src/scheduler/config.ts";

test("normalizeApiUrl: http/https/bare/ws forms all end in /ws", () => {
  assert.equal(normalizeApiUrl("http://10.0.0.5:6767"), "ws://10.0.0.5:6767/ws");
  assert.equal(normalizeApiUrl("https://paseo.example.com"), "wss://paseo.example.com/ws");
  assert.equal(normalizeApiUrl("127.0.0.1:6767"), "ws://127.0.0.1:6767/ws");
  assert.equal(normalizeApiUrl("ws://h:1/ws"), "ws://h:1/ws");
  assert.equal(normalizeApiUrl("wss://h/prefix/"), "wss://h/prefix/ws");
});

test("normalizeApiUrl rejects embedded credentials and bad schemes", () => {
  assert.throws(() => normalizeApiUrl("ws://user:pw@h:1"), /must not embed credentials/);
  assert.throws(() => normalizeApiUrl("ftp://h"), /unsupported/);
  assert.throws(() => normalizeApiUrl(" "), /empty/);
});

test("parseEnvFile handles comments, quotes, export", () => {
  const e = parseEnvFile(`# c\nPASEO_API_URL=http://x:1\nexport PASEO_API_PASSWORD="p w"\nBAD LINE\nQ='q'\n`);
  assert.deepEqual(e, { PASEO_API_URL: "http://x:1", PASEO_API_PASSWORD: "p w", Q: "q" });
});

test("loadConfig: process env wins over env file; file is read from outside the repo", () => {
  const dir = mkdtempSync(join(tmpdir(), "cfg-"));
  const f = join(dir, "env");
  writeFileSync(f, "PASEO_API_URL=http://file:1\nPASEO_API_PASSWORD=filepw\nSCHEDULER_MY_AGENT_IDS=a,b\n");
  chmodSync(f, 0o600);
  const cfg = loadConfig({ repoRoot: dir, envFile: f, env: { PASEO_API_URL: "http://proc:2" } });
  assert.equal(cfg.apiUrl, "ws://proc:2/ws");
  assert.equal(cfg.password, "filepw");
  assert.equal((cfg as any).myAgentIds, undefined, "SCHEDULER_MY_AGENT_IDS is ignored: nothing is 'mine'");
  assert.equal(cfg.stateDir, join(dir, "state"));
  assert.equal(cfg.wakeWebhookUrl, null);
});

test("loadConfig: missing credentials -> clear error without values", () => {
  assert.throws(() => loadConfig({ repoRoot: "/x", envFile: "/nonexistent", env: {} }), /PASEO_API_URL is not set/);
  assert.throws(() => loadConfig({ repoRoot: "/x", envFile: "/nonexistent", env: { PASEO_API_URL: "h:1" } }), /PASEO_API_PASSWORD is not set/);
});

test("redact + describeConfig never expose the password, secret or webhook token", () => {
  const cfg = loadConfig({
    repoRoot: "/x", envFile: "/nonexistent",
    env: { PASEO_API_URL: "h:1", PASEO_API_PASSWORD: "hunter2-pw", PASEO_AGENT_WAKE_WEBHOOK_URL: "https://hooks.example/abc/TOKEN123", PASEO_AGENT_WAKE_WEBHOOK_SECRET: "whsec-999" },
  });
  const out = redact("failed with hunter2-pw at https://hooks.example/abc/TOKEN123 using whsec-999", cfg);
  assert.ok(!/hunter2-pw|TOKEN123|whsec-999/.test(out), out);
  const desc = JSON.stringify(describeConfig(cfg));
  assert.ok(!/hunter2-pw|TOKEN123|whsec-999/.test(desc), desc);
});
