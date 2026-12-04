
import { existsSync, readFileSync, writeFileSync } from "node:fs";

/**
 * Return the pid of another live process recorded in `pidPath`, or null if the
 * file is stale or names this process (the supervisor may write our pid before we start).
 */
export function foreignLivePid(pidPath: string, selfPid = process.pid): number | null {
  if (!existsSync(pidPath)) return null;
  const prev = Number.parseInt(readFileSync(pidPath, "utf8").trim(), 10);
  if (!Number.isFinite(prev) || prev <= 0 || prev === selfPid) return null;
  try {
    process.kill(prev, 0);
    return prev;
  } catch {
    return null;
  }
}

export function writePid(pidPath: string, pid = process.pid): void {
  writeFileSync(pidPath, String(pid));
}
