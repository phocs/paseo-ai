import { spawn, type ChildProcess } from "node:child_process";
import { randomBytes } from "node:crypto";
import { resolve } from "node:path";
import { createInterface } from "node:readline";

export interface ThrowawayDaemon {
  url: string;
  port: number;
  password: string;
  child: ChildProcess;
  stop(): Promise<void>;
}

/** Start a throwaway daemon on 127.0.0.1 in a child process. Never a real server. */
export async function startThrowawayDaemon(opts: { password?: string | null; timeoutMs?: number } = {}): Promise<ThrowawayDaemon> {
  const password = opts.password === null ? "" : (opts.password ?? `it-${randomBytes(9).toString("hex")}`);
  const child = spawn(process.execPath, [resolve(import.meta.dirname, "daemon-child.ts")], {
    env: { ...process.env, THROWAWAY_PASEO_PASSWORD: password, PASEO_API_PASSWORD: "", PASEO_API_URL: "" },
    stdio: ["pipe", "pipe", "pipe"],
  });
  let stderr = "";
  child.stderr!.on("data", (b) => (stderr = (stderr + b).slice(-4000)));
  const port = await new Promise<number>((res, rej) => {
    const t = setTimeout(() => { child.kill("SIGKILL"); rej(new Error(`throwaway daemon did not start: ${stderr}`)); }, opts.timeoutMs ?? 30_000);
    const rl = createInterface({ input: child.stdout! });
    rl.on("line", (l) => { try { const j = JSON.parse(l); if (j.port) { clearTimeout(t); res(j.port); } } catch { /* log line */ } });
    child.on("exit", (c) => { clearTimeout(t); rej(new Error(`throwaway daemon exited ${c}: ${stderr}`)); });
  });
  return {
    url: `http://127.0.0.1:${port}`,
    port,
    password,
    child,
    async stop() {
      if (child.exitCode !== null) return;
      const done = new Promise<void>((r) => child.once("exit", () => r()));
      child.kill("SIGTERM");
      const t = setTimeout(() => child.kill("SIGKILL"), 5_000);
      await done;
      clearTimeout(t);
    },
  };
}
