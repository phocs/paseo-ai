/**
 * Event-driven waiter for the durable ready queue.
 * Uses fs.watch on events.jsonl and ready.signal (not a sleep poll) so a new
 * ready append wakes the consumer in well under 2s.
 */
import { existsSync, mkdirSync, watch, type FSWatcher } from "node:fs";
import { join } from "node:path";
import { DurableQueue, type QueuedEvent } from "./durable-queue.ts";

export interface WaitForReadyOpts {
  stateDir: string;
  timeoutMs: number;
  chatId?: string;
  /** Advance the drain cursor (default true). */
  drain?: boolean;
  /** Optional injectable clock for deterministic tests. */
  now?: () => number;
  /**
   * Optional injectable watchers. Tests can drive onChange directly.
   * Default uses fs.watch on the queue file, its directory, and ready.signal.
   */
  watchFactory?: (paths: string[], onChange: () => void) => () => void;
}

/**
 * Block until at least one pending ready event is available (optionally for chatId).
 * Returns the drained (or peeked) events, or null on timeout.
 */
export async function waitForReady(opts: WaitForReadyOpts): Promise<QueuedEvent[] | null> {
  const drain = opts.drain !== false;
  const q = new DurableQueue(opts.stateDir);
  const take = (): QueuedEvent[] => {
    q.reload();
    return drain ? q.drain({ chatId: opts.chatId }) : q.peek({ chatId: opts.chatId, readyOnly: true });
  };

  const first = take();
  if (first.length) return first;

  mkdirSync(opts.stateDir, { recursive: true });
  const eventsPath = q.eventsPath;
  const signalPath = join(opts.stateDir, "ready.signal");

  return await new Promise<QueuedEvent[] | null>((resolve) => {
    let settled = false;
    let stopWatch: (() => void) | null = null;
    const finish = (hit: QueuedEvent[] | null) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      try { stopWatch?.(); } catch { /* */ }
      resolve(hit);
    };
    const onChange = () => {
      try {
        const hit = take();
        if (hit.length) finish(hit);
      } catch { /* keep watching */ }
    };
    const timer = setTimeout(() => finish(null), Math.max(0, opts.timeoutMs));
    timer.unref?.();

    if (opts.watchFactory) {
      stopWatch = opts.watchFactory([eventsPath, signalPath, opts.stateDir], onChange);
    } else {
      const watchers: FSWatcher[] = [];
      const track = (path: string) => {
        try { watchers.push(watch(path, onChange)); } catch { /* may not exist yet */ }
      };
      track(opts.stateDir);
      if (existsSync(eventsPath)) track(eventsPath);
      if (existsSync(signalPath)) track(signalPath);
      stopWatch = () => { for (const w of watchers) try { w.close(); } catch { /* */ } };
    }
    // Close the race between the first scan and the watch starting.
    onChange();
  });
}
