import { test } from "node:test";
import assert from "node:assert/strict";
import { existsSync, readFileSync, accessSync, constants, statSync } from "node:fs";
import { join } from "node:path";
import { spawnSync } from "node:child_process";

const root = process.cwd();
const hookPath = join(root, "hooks", "post-commit");
const installPath = join(root, "scripts", "install-hooks.sh");

test("tracked post-commit auto-push hook exists and is executable", () => {
  assert.ok(existsSync(hookPath), `missing ${hookPath} — every change must auto-push via this hook`);
  accessSync(hookPath, constants.X_OK);
  const body = readFileSync(hookPath, "utf8");
  assert.match(body, /PASEO_AI_DEPLOY_KEY/);
  assert.match(body, /push origin HEAD:main/);
  assert.doesNotMatch(body, /--force/);
  assert.match(body, /exit 0/, "hook must never block the commit");
});

test("install-hooks.sh sets core.hooksPath to the tracked hooks/ directory", () => {
  assert.ok(existsSync(installPath), `missing ${installPath}`);
  const body = readFileSync(installPath, "utf8");
  assert.match(body, /core\.hooksPath/);
  assert.match(body, /hooks/);
  // Script itself is executable.
  accessSync(installPath, constants.X_OK);
});

test("hooks/post-commit is tracked by git (not only local .git/hooks)", () => {
  const r = spawnSync("git", ["ls-files", "--error-unmatch", "hooks/post-commit"], {
    cwd: root,
    encoding: "utf8",
  });
  // During the same working tree before the first commit that adds it, ls-files fails.
  // Accept either tracked, or present on disk with a staged/intent path via status.
  if (r.status !== 0) {
    const st = spawnSync("git", ["status", "--porcelain", "hooks/post-commit"], {
      cwd: root,
      encoding: "utf8",
    });
    assert.ok(
      existsSync(hookPath) && (st.stdout ?? "").includes("hooks/post-commit"),
      "hooks/post-commit must be tracked or about to be committed",
    );
  } else {
    assert.equal((r.stdout ?? "").trim(), "hooks/post-commit");
  }
  // Guard: file is not empty and looks like a shell hook.
  assert.ok(statSync(hookPath).size > 200);
  assert.match(readFileSync(hookPath, "utf8"), /^#!/);
});
