import { PaseoStageError } from "./errors.ts";

/**
 * Connection settings. The password lives in a closure, never on an enumerable property, so it
 * cannot leak through JSON.stringify / util.inspect / logging of the config object.
 */
export interface ConnectionConfig {
  /** WebSocket URL ending in /ws (ws:// or wss://). */
  readonly wsUrl: string;
  /** Origin for the plain HTTP endpoints (/api/health, /api/status). */
  readonly httpUrl: string;
  readonly host: string;
  readonly port: number;
  readonly secure: boolean;
  readonly hasPassword: boolean;
  /** Only the session uses this; never log the result. */
  password(): string | undefined;
  toJSON(): Record<string, unknown>;
}

/**
 * Accepts `https://host`, `http://host:6767`, `wss://host/ws`, `ws://host:6767`, or bare `host[:port]`
 * (bare hosts: loopback => ws://, anything else => wss://).
 */
export function normalizeUrl(input: string): { wsUrl: string; httpUrl: string; host: string; port: number; secure: boolean } {
  const raw = input.trim();
  if (!raw) throw new PaseoStageError("config", "PASEO_API_URL is empty", { retryable: false });
  let s = raw;
  if (!/^[a-z]+:\/\//i.test(s)) {
    const isLocal = /^(localhost|127\.|\[::1\])/i.test(s);
    s = `${isLocal ? "http" : "https"}://${s}`;
  }
  let u: URL;
  try {
    u = new URL(s);
  } catch {
    throw new PaseoStageError("config", `PASEO_API_URL is not a valid URL`, { retryable: false });
  }
  const proto = u.protocol.toLowerCase();
  const secure = proto === "https:" || proto === "wss:";
  if (!["http:", "https:", "ws:", "wss:"].includes(proto)) {
    throw new PaseoStageError("config", `unsupported URL scheme ${proto}`, { retryable: false });
  }
  if (u.username || u.password) throw new PaseoStageError("config", "do not put credentials in PASEO_API_URL; use PASEO_API_PASSWORD", { retryable: false });
  const port = u.port ? Number(u.port) : secure ? 443 : 80;
  const hostPort = u.port ? `${u.hostname}:${u.port}` : u.hostname;
  let path = u.pathname.replace(/\/+$/, "");
  if (!path.endsWith("/ws")) path = `${path}/ws`;
  return {
    wsUrl: `${secure ? "wss" : "ws"}://${hostPort}${path}`,
    httpUrl: `${secure ? "https" : "http"}://${hostPort}${path.replace(/\/ws$/, "")}`,
    host: u.hostname.replace(/^\[|\]$/g, ""),
    port,
    secure,
  };
}

export function makeConfig(opts: { url: string; password?: string | null }): ConnectionConfig {
  const n = normalizeUrl(opts.url);
  const pw = opts.password && opts.password.length > 0 ? opts.password : undefined;
  const view = { wsUrl: n.wsUrl, httpUrl: n.httpUrl, host: n.host, port: n.port, secure: n.secure, hasPassword: !!pw };
  return Object.freeze({
    ...view,
    password: () => pw,
    toJSON: () => ({ ...view, password: pw ? "***" : null }),
    [Symbol.for("nodejs.util.inspect.custom")]: () => ({ ...view, password: pw ? "***" : null }),
  });
}

/** Read PASEO_API_URL / PASEO_API_PASSWORD from the environment (or an explicit env object). */
export function configFromEnv(env: NodeJS.ProcessEnv = process.env): ConnectionConfig {
  const url = env.PASEO_API_URL;
  if (!url) throw new PaseoStageError("config", "PASEO_API_URL is not set", { retryable: false });
  return makeConfig({ url, password: env.PASEO_API_PASSWORD ?? null });
}
