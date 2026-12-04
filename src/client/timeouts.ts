import { PaseoTimeoutError, type Stage } from "./errors.ts";

/** Default per-stage budgets (ms). Every network step is bounded; nothing waits forever. */
export const DEFAULT_TIMEOUTS = {
  dns: 5_000,
  tcp: 5_000,
  tls: 8_000,
  http: 8_000,
  connect: 15_000,
  request: 20_000,
  subscribe: 15_000,
  close: 5_000,
} as const;
export type Timeouts = { -readonly [K in keyof typeof DEFAULT_TIMEOUTS]: number };

/** Race `work` against a timer; on timeout run `onTimeout` (e.g. tear the socket down) and reject. */
export async function withTimeout<T>(stage: Stage, ms: number, work: Promise<T> | (() => Promise<T>), opts: { what?: string; onTimeout?: () => unknown } = {}): Promise<T> {
  const p = typeof work === "function" ? work() : work;
  let timer: NodeJS.Timeout | undefined;
  const t = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      try { opts.onTimeout?.(); } catch { /* ignore */ }
      reject(new PaseoTimeoutError(stage, ms, opts.what));
    }, ms);
    timer.unref?.();
  });
  try {
    return await Promise.race([p, t]);
  } finally {
    clearTimeout(timer);
  }
}
