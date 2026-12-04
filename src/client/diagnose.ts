import { lookup } from "node:dns/promises";
import net from "node:net";
import tls from "node:tls";
import type { ConnectionConfig } from "./config.ts";
import type { Stage } from "./errors.ts";
import { DEFAULT_TIMEOUTS, withTimeout, type Timeouts } from "./timeouts.ts";

export interface DiagnoseStep {
  stage: Stage;
  ok: boolean;
  ms: number;
  detail?: string;
  error?: string;
}
export interface DiagnoseReport {
  ok: boolean;
  failedStage: Stage | null;
  steps: DiagnoseStep[];
}

/**
 * Unauthenticated, password-free reachability probe: DNS -> TCP -> TLS -> GET /api/health.
 * Each step has its own timeout, so a hang is attributed to exactly one stage.
 */
export async function diagnose(cfg: ConnectionConfig, timeouts: Partial<Timeouts> = {}): Promise<DiagnoseReport> {
  const t = { ...DEFAULT_TIMEOUTS, ...timeouts };
  const steps: DiagnoseStep[] = [];
  const run = async (stage: Stage, ms: number, fn: () => Promise<string | undefined>): Promise<boolean> => {
    const t0 = Date.now();
    try {
      const detail = await withTimeout(stage, ms, fn);
      steps.push({ stage, ok: true, ms: Date.now() - t0, ...(detail ? { detail } : {}) });
      return true;
    } catch (e: any) {
      steps.push({ stage, ok: false, ms: Date.now() - t0, error: String(e?.message ?? e).slice(0, 300) });
      return false;
    }
  };
  let address = cfg.host;
  const ok =
    (await run("dns", t.dns, async () => {
      const r = await lookup(cfg.host);
      address = r.address;
      return r.address;
    })) &&
    (await run("tcp", t.tcp, () => new Promise<string | undefined>((res, rej) => {
      const s = net.connect({ host: address, port: cfg.port });
      s.once("connect", () => { s.destroy(); res(`${address}:${cfg.port}`); });
      s.once("error", (e) => { s.destroy(); rej(e); });
      s.setTimeout(t.tcp, () => s.destroy(new Error("tcp timeout")));
    }))) &&
    (!cfg.secure || (await run("tls", t.tls, () => new Promise<string | undefined>((res, rej) => {
      const s = tls.connect({ host: address, port: cfg.port, servername: cfg.host, ALPNProtocols: ["http/1.1"] });
      s.once("secureConnect", () => { const p = s.getProtocol(); s.destroy(); res(String(p)); });
      s.once("error", (e) => { s.destroy(); rej(e); });
    })))) &&
    (await run("http", t.http, async () => {
      const r = await fetch(`${cfg.httpUrl}/api/health`, { signal: AbortSignal.timeout(t.http) });
      if (!r.ok) throw new Error(`GET /api/health -> ${r.status}`);
      return `health ${r.status}`;
    }));
  const failed = steps.find((s) => !s.ok);
  return { ok: !!ok, failedStage: failed?.stage ?? null, steps };
}
