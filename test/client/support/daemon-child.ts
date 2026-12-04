// Child process: a THROWAWAY in-memory-provider Paseo daemon on 127.0.0.1 (random port), using the
// server package's own test harness (fake claude/codex/opencode providers, temp PASEO_HOME).
// Reads its password from env THROWAWAY_PASEO_PASSWORD, prints {"port":N} on stdout, exits on SIGTERM
// and removes its temp dirs.
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

const root = resolve(import.meta.dirname, "../../..");
const mod = await import(pathToFileURL(resolve(root, "node_modules/@getpaseo/server/dist/server/server/test-utils/paseo-daemon.js")).href);
const password = process.env.THROWAWAY_PASEO_PASSWORD || undefined;
// The daemon stores/compares a bcrypt hash of daemon.auth.password (as the real CLI does).
const { hashDaemonPassword } = await import("@getpaseo/server/auth");
const d = await mod.createTestPaseoDaemon({ listen: "127.0.0.1", auth: password ? { password: hashDaemonPassword(password) } : undefined, mcpEnabled: false });
process.stdout.write(JSON.stringify({ port: d.port }) + "\n");
let closing = false;
const shutdown = async () => {
  if (closing) return;
  closing = true;
  await d.close().catch(() => {});
  process.exit(0);
};
process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
process.on("disconnect", shutdown);
// Parent died (stdin pipe closed): never leave an orphan daemon behind.
process.stdin.on("end", shutdown);
process.stdin.on("error", shutdown);
process.stdin.resume();
