/**
 * Every failure the client raises names the stage it happened in, so a hang or failure can be
 * attributed (DNS vs TCP vs TLS vs WebSocket upgrade vs hello/auth vs a request) without logs.
 */
export type Stage =
  | "config"
  | "dns"
  | "tcp"
  | "tls"
  | "http"
  | "connect" // WebSocket upgrade + hello handshake inside the SDK
  | "auth"
  | "request"
  | "subscribe"
  | "write-guard"
  | "session"
  | "close";

export class PaseoStageError extends Error {
  readonly stage: Stage;
  /** true when retrying later may help (network blips); false for auth/config/guard failures. */
  readonly retryable: boolean;
  readonly code: string | undefined;
  constructor(stage: Stage, message: string, opts: { retryable?: boolean; code?: string; cause?: unknown } = {}) {
    super(`[${stage}] ${message}`, opts.cause !== undefined ? { cause: opts.cause } : undefined);
    this.name = "PaseoStageError";
    this.stage = stage;
    this.retryable = opts.retryable ?? (stage !== "auth" && stage !== "config" && stage !== "write-guard");
    this.code = opts.code;
  }
}

export class PaseoTimeoutError extends PaseoStageError {
  readonly timeoutMs: number;
  constructor(stage: Stage, timeoutMs: number, what?: string) {
    super(stage, `${what ?? stage} timed out after ${timeoutMs} ms`, { retryable: true, code: "ETIMEDOUT" });
    this.name = "PaseoTimeoutError";
    this.timeoutMs = timeoutMs;
  }
}

/** Remove every occurrence of each secret from a string. */
export function redact(text: string, secrets: readonly (string | null | undefined)[]): string {
  let out = text;
  for (const s of secrets) if (s && s.length >= 3) out = out.split(s).join("***");
  return out;
}

/** Wrap anything thrown by the SDK/network into a PaseoStageError with secrets redacted. */
export function toStageError(stage: Stage, err: unknown, secrets: readonly (string | null | undefined)[] = []): PaseoStageError {
  if (err instanceof PaseoStageError) return err;
  const e = err as any;
  const msg = redact(String(e?.message ?? e), secrets);
  if (e?.name === "DaemonAuthenticationError" || /incorrect password|password required|unauthori[sz]ed|\b401\b/i.test(msg)) {
    return new PaseoStageError("auth", `authentication failed: ${msg}`, { retryable: false, code: e?.reason ?? "auth" });
  }
  // Never chain the raw error as `cause`: it may carry the password (headers, subprotocol).
  return new PaseoStageError(stage, msg, { code: typeof e?.code === "string" ? e.code : undefined });
}
