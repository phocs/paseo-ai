import type { PaseoApi } from "./api.ts";
import type { ReconcileDiff, Registry } from "./registry.ts";
import type { ChatSnapshot } from "./types.ts";

const MAX_PAGES = 100; // safety cap: 100 pages x pageSize chats

export interface DiscoveryOptions {
  pageSize: number;
  includeBackground: boolean;
  now?: string;
}

export interface DiscoveryResult {
  snapshots: ChatSnapshot[];
  diff: ReconcileDiff;
}

/** List ALL active chats (following pagination) without touching the registry. */
export async function listAllChats(api: PaseoApi, opts: Pick<DiscoveryOptions, "pageSize" | "includeBackground">): Promise<ChatSnapshot[]> {
  const out: ChatSnapshot[] = [];
  const seenIds = new Set<string>();
  let cursor: string | null = null;
  for (let page = 0; page < MAX_PAGES; page++) {
    const res = await api.listChatsPage({ cursor, pageSize: opts.pageSize, includeBackground: opts.includeBackground });
    for (const c of res.chats) {
      if (!seenIds.has(c.id)) {
        seenIds.add(c.id);
        out.push(c);
      }
    }
    if (!res.nextCursor) return out;
    if (res.nextCursor === cursor) throw new Error("discovery: server returned the same page cursor twice");
    cursor = res.nextCursor;
  }
  throw new Error(`discovery: more than ${MAX_PAGES} pages; refusing to reconcile a possibly partial listing`);
}

/**
 * One discovery pass: fetch the full listing, then reconcile the registry.
 * If listing throws (network, auth, partial pages) the registry is left untouched, so a flaky
 * connection can never make live chats look destroyed.
 */
export async function discover(api: PaseoApi, registry: Registry, opts: DiscoveryOptions): Promise<DiscoveryResult> {
  const snapshots = await listAllChats(api, opts);
  const diff = registry.reconcile(snapshots, opts.now);
  registry.save(opts.now);
  return { snapshots, diff };
}
