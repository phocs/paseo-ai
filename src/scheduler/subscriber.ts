import { isBorrowed, type AddressingContext } from "./addressing.ts";
import type { PaseoApi, Subscription, TimelineLiveEvent } from "./api.ts";
import { eventsFromRows } from "./addressing.ts";
import type { Registry } from "./registry.ts";
import type { ChatSnapshot, SchedulerEvent } from "./types.ts";

export interface SubscriberOptions {
  onEvents: (events: SchedulerEvent[]) => void;
}

/**
 * Live per-chat timeline subscriptions on the single multiplexed /ws socket.
 * Only BORROWED chats are subscribed; releasing a chat drops its subscription on the next sync(). After a drop, discard this instance and build a
 * new one against a fresh API client (never reuse a stuck socket).
 */
export class TimelineSubscriber {
  private readonly subs = new Map<string, Subscription>();
  readonly api: PaseoApi;
  readonly registry: Registry;
  ctx: AddressingContext;
  readonly opts: SubscriberOptions;

  constructor(api: PaseoApi, registry: Registry, ctx: AddressingContext, opts: SubscriberOptions) {
    this.api = api;
    this.registry = registry;
    this.ctx = ctx;
    this.opts = opts;
  }

  /**
   * Make subscriptions match the borrowed set: subscribe newly borrowed chats, drop released ones.
   * Pass a fresh ctx after borrow()/release().
   */
  async sync(snapshots: ChatSnapshot[], ctx: AddressingContext = this.ctx): Promise<string[]> {
    this.ctx = ctx;
    const borrowed = snapshots.filter((s) => isBorrowed(s, this.ctx) && !s.archivedAt);
    const borrowedIds = new Set(borrowed.map((s) => s.id));
    for (const id of [...this.subs.keys()]) {
      if (!borrowedIds.has(id)) this.drop(id);
    }
    if (typeof this.api.subscribeTimeline !== "function") return [];
    const added: string[] = [];
    for (const snap of borrowed) {
      if (this.subs.has(snap.id)) continue;
      const sub = this.api.subscribeTimeline(snap.id, (ev) => this.onEvent(snap, ev));
      this.subs.set(snap.id, sub);
      added.push(snap.id);
      try {
        await sub.ready;
      } catch (err: any) {
        this.drop(snap.id);
        throw err;
      }
    }
    return added;
  }

  get subscribed(): string[] {
    return [...this.subs.keys()];
  }

  close(): void {
    for (const id of [...this.subs.keys()]) this.drop(id);
  }

  private drop(id: string): void {
    const s = this.subs.get(id);
    this.subs.delete(id);
    try { s?.unsubscribe(); } catch { /* */ }
  }

  private onEvent(snap: ChatSnapshot, ev: TimelineLiveEvent): void {
    const entry = this.registry.get(snap.id);
    if (!entry) return;
    if (ev.kind === "reset") {
      if (ev.endCursor) entry.cursor = ev.endCursor;
      this.registry.save();
      return; // next catch-up refetch will re-baseline; do not replay
    }
    if (ev.kind === "error") return;
    if (ev.endCursor) entry.cursor = ev.endCursor;
    const events = eventsFromRows(ev.rows, snap, this.ctx);
    if (events.length) this.opts.onEvents(events);
    this.registry.save();
  }
}
