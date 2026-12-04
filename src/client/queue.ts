/**
 * Bounded in-memory queue: the WebSocket reader only calls push() (never waits).
 * A single consumer pulls one event at a time. When full, the oldest item is dropped.
 */
export class EventQueue<T = unknown> {
  readonly capacity: number;
  private readonly buf: T[] = [];
  private readonly waiters: Array<(v: T) => void> = [];
  private readonly onDrop?: (dropped: number, item: T) => void;
  private _dropped = 0;
  constructor(capacity = 1024, onDrop?: (dropped: number, item: T) => void) {
    if (capacity < 1) throw new Error("EventQueue capacity must be >= 1");
    this.capacity = capacity;
    this.onDrop = onDrop;
  }
  get size(): number { return this.buf.length; }
  get dropped(): number { return this._dropped; }
  get pendingWaiters(): number { return this.waiters.length; }

  /** Non-blocking. Never waits on the consumer. */
  push(item: T): void {
    const w = this.waiters.shift();
    if (w) { w(item); return; }
    if (this.buf.length >= this.capacity) {
      const evicted = this.buf.shift() as T;
      this._dropped += 1;
      this.onDrop?.(this._dropped, evicted);
    }
    this.buf.push(item);
  }

  /** Pull the next item, waiting if the queue is empty. One at a time. */
  pull(): Promise<T> {
    if (this.buf.length) return Promise.resolve(this.buf.shift() as T);
    return new Promise<T>((resolve) => { this.waiters.push(resolve); });
  }

  tryPull(): T | null {
    return this.buf.length ? (this.buf.shift() as T) : null;
  }
}
