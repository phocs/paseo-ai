import { readFileSync, statSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";

export interface Config {
  apiUrl: string; // normalized ws(s)://host:port/ws
  password: string; // NEVER log; use redact()
  stateDir: string;
  pollIntervalMs: number; // interval between live-subscription health catch-ups while a session is open
  sessionTtlMs: number; // auto-detach after this; 0 means "once" (open, one pass, detach)
  connectTimeoutMs: number; // DNS+TLS+WS upgrade+hello/server_info
  rpcTimeoutMs: number; // each list/timeline RPC
  reconnectBaseMs: number;
  reconnectMaxMs: number;
  removeAfterMisses: number; // consecutive discoveries a chat may be missing before removal
  includeBackground: boolean;
  pageSize: number;
  timelinePageLimit: number;
  mentionPatterns: RegExp[];
  wakeWebhookUrl: string | null;
  wakeWebhookSecret: string | null;
  wakeWebhookAuth: "bearer" | "hmac" | "none"; // how the secret is presented to the webhook
}

export const DEFAULT_ENV_FILE = join(homedir(), ".config", "paseo-scheduler", "env");

/** Parse a dotenv-style file (KEY=VALUE, # comments, optional quotes). Never throws on missing file. */
export function parseEnvFile(text: string): Record<string, string> {
  const out: Record<string, string> = {};
  for (const raw of text.split(/\r?\n/)) {
    const line = raw.trim();
    if (!line || line.startsWith("#")) continue;
    const m = /^(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)$/.exec(line);
    if (!m) continue;
    let v = m[2].trim();
    if ((v.startsWith('"') && v.endsWith('"')) || (v.startsWith("'") && v.endsWith("'"))) v = v.slice(1, -1);
    out[m[1]] = v;
  }
  return out;
}

/** Accepts http(s)://host:port, ws(s)://host:port[/ws], bare host:port. Returns ws(s) URL ending in /ws. */
export function normalizeApiUrl(input: string): string {
  let s = input.trim();
  if (!s) throw new Error("PASEO_API_URL is empty");
  if (!/^[a-z]+:\/\//i.test(s)) s = `ws://${s}`;
  const u = new URL(s);
  if (u.protocol === "http:") u.protocol = "ws:";
  else if (u.protocol === "https:") u.protocol = "wss:";
  else if (u.protocol !== "ws:" && u.protocol !== "wss:") throw new Error(`unsupported PASEO_API_URL scheme: ${u.protocol}`);
  // Never carry credentials in the URL: they would leak into logs.
  if (u.username || u.password) throw new Error("PASEO_API_URL must not embed credentials; use PASEO_API_PASSWORD");
  u.search = "";
  u.hash = "";
  if (!u.pathname.endsWith("/ws")) u.pathname = (u.pathname.replace(/\/$/, "") || "") + "/ws";
  return u.toString();
}

function list(v: string | undefined): string[] {
  return (v ?? "").split(",").map((s) => s.trim()).filter(Boolean);
}
function int(v: string | undefined, d: number): number {
  const n = Number.parseInt(v ?? "", 10);
  return Number.isFinite(n) && n >= 0 ? n : d;
}

export const DEFAULT_MENTIONS = [process.env.PASEO_AGENT_NAME || "paseo-agent", "\\bstakeholder\\b"];

export interface LoadOptions {
  env?: NodeJS.ProcessEnv;
  envFile?: string; // path; defaults to PASEO_SCHEDULER_ENV_FILE or DEFAULT_ENV_FILE
  repoRoot: string;
  requireCredentials?: boolean; // false for fixture-only/test usage
}

export function loadConfig(opts: LoadOptions): Config {
  const procEnv = opts.env ?? process.env;
  const envFile = opts.envFile ?? procEnv.PASEO_SCHEDULER_ENV_FILE ?? DEFAULT_ENV_FILE;
  let fileEnv: Record<string, string> = {};
  try {
    const st = statSync(envFile);
    if (st.mode & 0o077) {
      process.stderr.write(`warning: ${envFile} is accessible by group/others; chmod 600 it\n`);
    }
    fileEnv = parseEnvFile(readFileSync(envFile, "utf8"));
  } catch {
    /* no env file: fine, process env only */
  }
  const e = (k: string): string | undefined => procEnv[k] ?? fileEnv[k]; // process env wins over file

  const url = e("PASEO_API_URL");
  const password = e("PASEO_API_PASSWORD") ?? "";
  if (opts.requireCredentials !== false) {
    if (!url) throw new Error(`PASEO_API_URL is not set (env or ${envFile})`);
    if (!password) throw new Error(`PASEO_API_PASSWORD is not set (env or ${envFile})`);
  }
  const mentionSrc = list(e("SCHEDULER_MENTION_PATTERNS"));
  return {
    apiUrl: url ? normalizeApiUrl(url) : "ws://127.0.0.1:6767/ws",
    password,
    stateDir: e("SCHEDULER_STATE_DIR") ?? join(opts.repoRoot, "state"),
    pollIntervalMs: int(e("SCHEDULER_POLL_INTERVAL_MS"), 15_000),
    sessionTtlMs: int(e("SCHEDULER_SESSION_TTL_MS"), 15 * 60_000),
    connectTimeoutMs: Math.max(1_000, int(e("SCHEDULER_CONNECT_TIMEOUT_MS"), 15_000)),
    rpcTimeoutMs: Math.max(1_000, int(e("SCHEDULER_RPC_TIMEOUT_MS"), 15_000)),
    reconnectBaseMs: Math.max(250, int(e("SCHEDULER_RECONNECT_BASE_MS"), 1_000)),
    reconnectMaxMs: Math.max(1_000, int(e("SCHEDULER_RECONNECT_MAX_MS"), 30_000)),
    removeAfterMisses: Math.max(1, int(e("SCHEDULER_REMOVE_AFTER_MISSES"), 2)),
    includeBackground: (e("SCHEDULER_INCLUDE_BACKGROUND") ?? "true") !== "false",
    pageSize: Math.min(200, Math.max(1, int(e("SCHEDULER_PAGE_SIZE"), 100))),
    timelinePageLimit: Math.max(1, int(e("SCHEDULER_TIMELINE_LIMIT"), 50)),
    mentionPatterns: (mentionSrc.length ? mentionSrc : DEFAULT_MENTIONS).map((p) => new RegExp(p, "i")),
    wakeWebhookUrl: e("PASEO_AGENT_WAKE_WEBHOOK_URL") || null,
    wakeWebhookSecret: e("PASEO_AGENT_WAKE_WEBHOOK_SECRET") || null,
    wakeWebhookAuth: ((): "bearer" | "hmac" | "none" => { const a = e("PASEO_AGENT_WAKE_WEBHOOK_AUTH"); return a === "hmac" || a === "none" ? a : "bearer"; })(),
  };
}

/** Replace secrets in any string before it is logged or written. */
export function redact(text: string, cfg: Pick<Config, "password" | "wakeWebhookSecret" | "wakeWebhookUrl">): string {
  let out = text;
  for (const s of [cfg.password, cfg.wakeWebhookSecret]) {
    if (s && s.length >= 3) out = out.split(s).join("***");
  }
  if (cfg.wakeWebhookUrl) {
    // webhook URLs frequently embed a token in the path/query
    try {
      const u = new URL(cfg.wakeWebhookUrl);
      out = out.split(cfg.wakeWebhookUrl).join(`${u.origin}/***`);
    } catch {
      /* ignore */
    }
  }
  return out;
}

/** Safe-to-print view of the config (no secrets). */
export function describeConfig(cfg: Config): Record<string, unknown> {
  let wakeHost: string | null = null;
  if (cfg.wakeWebhookUrl) {
    try { wakeHost = new URL(cfg.wakeWebhookUrl).origin; } catch { wakeHost = "(invalid url)"; }
  }
  return {
    apiUrl: cfg.apiUrl,
    password: cfg.password ? "(set)" : "(missing)",
    stateDir: cfg.stateDir,
    pollIntervalMs: cfg.pollIntervalMs,
    sessionTtlMs: cfg.sessionTtlMs,
    connectTimeoutMs: cfg.connectTimeoutMs,
    rpcTimeoutMs: cfg.rpcTimeoutMs,
    wakeWebhook: wakeHost ? `${wakeHost}/*** (secret ${cfg.wakeWebhookSecret ? "set" : "unset"})` : "(none: log fallback)",
  };
}
