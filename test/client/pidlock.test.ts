import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, writeFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { foreignLivePid } from "../../src/client/pidlock.ts";

test("foreignLivePid: stale, self, and missing pidfiles are not a second instance; a live other pid is", () => {
  const d = mkdtempSync(join(tmpdir(), "pid-"));
  const f = join(d, "daemon.pid");
  assert.equal(foreignLivePid(f, process.pid), null, "missing");
  writeFileSync(f, String(process.pid));
  assert.equal(foreignLivePid(f, process.pid), null, "self (supervisor pre-wrote our pid)");
  writeFileSync(f, "99999999");
  assert.equal(foreignLivePid(f, process.pid), null, "stale");
  // A definitely-live other process: this test's pid, seen as a different selfPid.
  writeFileSync(f, String(process.pid));
  assert.equal(foreignLivePid(f, process.pid + 1), process.pid);
  rmSync(d, { recursive: true, force: true });
});
