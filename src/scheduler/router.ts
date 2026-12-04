import { appendFileSync, mkdirSync } from "node:fs";
import { dirname } from "node:path";
import { createHmac } from "node:crypto";
import type { SchedulerEvent, Urgency } from "./types.ts";

// A mention is urgent when it reads like a blocking question / approval request / failure.
const URGENT_TEXT =
  /(\?\s*$|\b(approv(e|al)|permission|confirm|blocked|blocker|need(s)? (your|a) (decision|input|answer|go-?ahead)|waiting (for|on) (you|approval)|please (decide|advise|respond|reply)|urgent|asap|failed|failure|cannot proceed|can't proceed)\b)/im;

export function classify(ev: SchedulerEvent): { urgency: Urgency; why: string } {
  switch (ev.kind) {
    case "permission":
      return { urgency: "urgent", why: "approval/question pending" };
    case "error":
      return { urgency: "urgent", why: "error/failure" };
    case "finished":
      return ev.reason === "borrowed"
        ? { urgency: "urgent", why: "finished turn on a chat I borrowed" }
        : { urgency: "deferred", why: "finished turn (not borrowed)" };
    case "mention":
      return URGENT_TEXT.test(ev.text)
        ? { urgency: "urgent", why: "mention reads as blocking question/approval/failure" }
        : { urgency: "deferred", why: "informational mention" };
    case "chat_removed":
      return { urgency: "deferred", why: "housekeeping" };
  }
}

// ---------- sinks ----------

export interface WakeSink {
  /** Deliver urgent events. Must not throw for delivery failures it can absorb; throw to signal "not delivered". */
  wake(events: SchedulerEvent[]): Promise<void>;
}

export interface InboxSink {
  append(events: SchedulerEvent[]): void;
}

export class JsonlInbox implements InboxSink {
  readonly path: string;
  constructor(path: string) {
    this.path = path;
  }
  append(events: SchedulerEvent[]): void {
    if (!events.length) return;
    mkdirSync(dirname(this.path), { recursive: true });
    appendFileSync(this.path, events.map((e) => JSON.stringify(e)).join("\n") + "\n", { mode: 0o600 });
  }
}

/** Fallback when no webhook is configured: append to a log file (never stdout secrets; events carry no credentials). */
export class LogWakeSink implements WakeSink {
  readonly path: string;
  constructor(path: string) {
    this.path = path;
  }
  async wake(events: SchedulerEvent[]): Promise<void> {
    mkdirSync(dirname(this.path), { recursive: true });
    appendFileSync(this.path, JSON.stringify({ wouldWakeAt: new Date().toISOString(), events }) + "\n", { mode: 0o600 });
  }
}

export interface WebhookOptions {
  url: string;
  secret: string | null;
  auth: "bearer" | "hmac" | "none";
  fetchImpl?: typeof fetch;
  retries?: number;
  retryDelayMs?: number;
}

/** POSTs {source, sentAt, count, events[]} to PASEO_AGENT_WAKE_WEBHOOK_URL. */
export class WebhookWakeSink implements WakeSink {
  readonly opts: WebhookOptions;
  constructor(opts: WebhookOptions) {
    this.opts = opts;
  }
  async wake(events: SchedulerEvent[]): Promise<void> {
    const body = JSON.stringify({
      source: "paseo-scheduler",
      sentAt: new Date().toISOString(),
      count: events.length,
      summary: events.map((e) => `[${e.kind}] ${e.chatTitle ?? e.chatId}: ${e.text}`).join("\n").slice(0, 2000),
      events,
    });
    const headers: Record<string, string> = { "content-type": "application/json", "user-agent": "paseo-scheduler/0.1" };
    const { secret, auth } = this.opts;
    if (secret && auth !== "none") {
      if (auth === "bearer") headers.authorization = `Bearer ${secret}`;
      headers["x-scheduler-signature"] = `sha256=${createHmac("sha256", secret).update(body).digest("hex")}`;
    }
    const f = this.opts.fetchImpl ?? fetch;
    const attempts = (this.opts.retries ?? 3);
    let lastErr = "";
    for (let i = 0; i < attempts; i++) {
      try {
        const res = await f(this.opts.url, { method: "POST", headers, body, signal: AbortSignal.timeout(10_000) });
        if (res.ok) return;
        lastErr = `HTTP ${res.status}`;
        if (res.status >= 400 && res.status < 500 && res.status !== 429) break; // client error: retrying will not help
      } catch (e: any) {
        lastErr = String(e?.message ?? e);
      }
      if (i < attempts - 1) await new Promise((r) => setTimeout(r, (this.opts.retryDelayMs ?? 1000) * 2 ** i));
    }
    throw new Error(`wake webhook failed: ${lastErr}`); // message never includes URL or secret
  }
}

// ---------- router ----------

export interface RouteResult {
  urgent: SchedulerEvent[];
  deferred: SchedulerEvent[];
  wakeError: string | null;
}

/**
 * Classifies events, writes ALL of them to the inbox (so nothing is lost if a wake fails),
 * and sends the urgent ones to the wake sink as one batch.
 */
export class Router {
  private readonly seen = new Set<string>();
  private retryQueue: SchedulerEvent[] = []; // urgent events whose wake failed; re-sent next call
  readonly inbox: InboxSink;
  readonly wake: WakeSink;
  constructor(inbox: InboxSink, wake: WakeSink) {
    this.inbox = inbox;
    this.wake = wake;
  }

  async route(events: SchedulerEvent[]): Promise<RouteResult> {
    const urgent: SchedulerEvent[] = [];
    const deferred: SchedulerEvent[] = [];
    for (const ev of events) {
      if (this.seen.has(ev.id)) continue; // in-process dedupe; persisted dedupe lives in cursors/seen* fields
      this.seen.add(ev.id);
      if (this.seen.size > 5000) this.seen.delete(this.seen.values().next().value as string);
      const { urgency } = classify(ev);
      const routed = { ...ev, urgency };
      (urgency === "urgent" ? urgent : deferred).push(routed);
    }
    this.inbox.append([...urgent, ...deferred]);
    let wakeError: string | null = null;
    const toWake = [...this.retryQueue, ...urgent];
    this.retryQueue = [];
    if (toWake.length) {
      try {
        await this.wake.wake(toWake);
      } catch (e: any) {
        wakeError = String(e?.message ?? e);
        this.retryQueue = toWake.slice(-200);
      }
    }
    return { urgent, deferred, wakeError };
  }
}
