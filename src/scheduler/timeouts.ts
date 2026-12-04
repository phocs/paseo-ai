/** Stage-labelled timeout so a hang is attributable (dns, tls, upgrade, handshake, rpc:…). */
export class TimeoutError extends Error {
  readonly stage: string;
  readonly timeoutMs: number;
  constructor(stage: string, timeoutMs: number) {
    super(`${stage}: timed out after ${timeoutMs}ms`);
    this.name = "TimeoutError";
    this.stage = stage;
    this.timeoutMs = timeoutMs;
  }
}

export function withTimeout<T>(promise: Promise<T>, timeoutMs: number, stage: string): Promise<T> {
  if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) return promise;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const deadline = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new TimeoutError(stage, timeoutMs)), timeoutMs);
  });
  return Promise.race([promise, deadline]).finally(() => {
    if (timer) clearTimeout(timer);
  });
}

/**
 * Run `connect()` with a hard deadline. If it hangs (e.g. SDK reconnect is enabled and
 * never settles), call `close()` so the socket is torn down and the promise rejects with
 * a stage-labelled TimeoutError. Never reuses the same client after a timeout.
 */
export async function connectWithDeadline(
  connect: () => Promise<void>,
  close: () => Promise<void>,
  timeoutMs: number,
  stage = "handshake",
): Promise<void> {
  try {
    await withTimeout(connect(), timeoutMs, stage);
  } catch (err) {
    await close().catch(() => {});
    throw err;
  }
}

export async function sleep(ms: number, shouldStop?: () => boolean): Promise<void> {
  const end = Date.now() + ms;
  while (Date.now() < end && !shouldStop?.()) {
    await new Promise((r) => setTimeout(r, Math.min(250, end - Date.now())));
  }
}

export function nextBackoff(prev: number, baseMs: number, maxMs: number): number {
  const start = prev > 0 ? prev * 2 : baseMs;
  return Math.min(maxMs, Math.max(baseMs, start));
}
