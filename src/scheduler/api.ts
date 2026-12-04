import type { ChatSnapshot, PendingPermission, TimelineCursor, TimelinePage, TimelineRow } from "./types.ts";
import { TimeoutError, connectWithDeadline, withTimeout } from "./timeouts.ts";
import { normalizeApiUrl } from "./config.ts";
export { TimeoutError } from "./timeouts.ts";

export type ChatListUpdate =
  | { kind: "snapshot"; chats: ChatSnapshot[] }
  | { kind: "upsert"; chats: ChatSnapshot[] }
  | { kind: "remove"; ids: string[] };

export type TimelineLiveEvent =
  | { kind: "rows"; rows: TimelineRow[]; endCursor: TimelineCursor | null }
  | { kind: "reset"; endCursor: TimelineCursor | null }
  | { kind: "error"; message: string };

export interface Subscription {
  ready: Promise<void>;
  unsubscribe: () => void;
}

/**
 * Transport boundary. Discovery, registry, subscriber and router are pure logic over these
 * shapes, testable with fixtures and independent of the SDK.
 *
 * The Paseo protocol is a single multiplexed WebSocket (`/ws`). Per-chat "connections" are
 * subscriptions on that one socket, not one socket per chat.
 */
export interface PaseoApi {
  listChatsPage(opts: { cursor: string | null; pageSize: number; includeBackground: boolean }): Promise<{
    chats: ChatSnapshot[];
    nextCursor: string | null;
  }>;
  /**
   * Timeline rows strictly after `cursor`. With cursor === null returns no rows but the current
   * tail cursor (used to baseline a newly discovered chat without replaying history).
   */
  fetchTimeline(chatId: string, opts: { cursor: TimelineCursor | null; limit: number }): Promise<TimelinePage>;
  /** Live directory updates on the same socket. Optional: FakeApi/tests may no-op. */
  subscribeChatList?(handler: (update: ChatListUpdate) => void): Subscription;
  /** Live timeline events on the same socket. History is not replayed; use fetchTimeline to catch up. */
  subscribeTimeline?(chatId: string, handler: (event: TimelineLiveEvent) => void): Subscription;
  close(): Promise<void>;
}

/** Auth/config problems that retrying will not fix (and could lock the account by hammering). */
export class FatalApiError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "FatalApiError";
  }
}

const asStr = (v: unknown): string | null => (typeof v === "string" ? v : null);

export function normalizeSnapshot(raw: any): ChatSnapshot {
  const labels: Record<string, string> = raw?.labels && typeof raw.labels === "object" ? { ...raw.labels } : {};
  const perms: PendingPermission[] = Array.isArray(raw?.pendingPermissions)
    ? raw.pendingPermissions.map((p: any) => ({
        id: String(p.id),
        name: asStr(p.name) ?? undefined,
        kind: asStr(p.kind) ?? undefined,
        title: asStr(p.title) ?? undefined,
        description: asStr(p.description) ?? undefined,
      }))
    : [];
  const reason = raw?.attentionReason;
  return {
    id: String(raw.id),
    title: asStr(raw.title),
    status: String(raw.status ?? "unknown"),
    cwd: asStr(raw.cwd) ?? undefined,
    provider: asStr(raw.provider) ?? undefined,
    createdAt: asStr(raw.createdAt) ?? undefined,
    updatedAt: asStr(raw.updatedAt) ?? "",
    archivedAt: asStr(raw.archivedAt),
    labels,
    parentId: labels["paseo.parent-agent-id"] ?? null,
    requiresAttention: raw.requiresAttention === true,
    attentionReason: reason === "finished" || reason === "error" || reason === "permission" ? reason : null,
    attentionTimestamp: asStr(raw.attentionTimestamp),
    pendingPermissions: perms,
    lastError: asStr(raw.lastError),
  };
}

export function normalizeTimelineEntry(e: any): TimelineRow {
  const item = e?.item ?? {};
  const type = String(item.type ?? "unknown");
  let text = "";
  if (type === "user_message" || type === "assistant_message" || type === "reasoning") text = String(item.text ?? "");
  else if (type === "error" || type === "notification") text = String(item.message ?? "");
  return {
    type,
    text,
    level: asStr(item.level) ?? undefined,
    timestamp: String(e?.timestamp ?? ""),
    seqEnd: Number(e?.seqEnd ?? 0),
    turnId: asStr(e?.turnId) ?? undefined,
  };
}

export function normalizeTimelinePayload(p: any): TimelinePage {
  return {
    epoch: String(p.epoch ?? ""),
    reset: p.reset === true,
    staleCursor: p.staleCursor === true,
    gap: p.gap === true,
    endCursor: p.endCursor ? { epoch: String(p.endCursor.epoch), seq: Number(p.endCursor.seq) } : null,
    rows: Array.isArray(p.entries) ? p.entries.map(normalizeTimelineEntry) : [],
  };
}

export interface ConnectSdkOptions {
  url: string;
  password: string;
  connectTimeoutMs?: number;
  rpcTimeoutMs?: number;
  /** Injected for tests. */
  clientFactory?: (cfg: any) => any;
}

/**
 * Fresh SDK client per call. Initial connect has reconnect DISABLED: the SDK's default
 * (reconnect on handshake timeout) would leave `connect()` pending forever — that was the
 * hang. After a session is established, Session creates a new client on drop rather than
 * reusing a stuck one.
 */
export async function connectSdkApi(opts: ConnectSdkOptions): Promise<PaseoApi> {
  const connectTimeoutMs = opts.connectTimeoutMs ?? 15_000;
  const rpcTimeoutMs = opts.rpcTimeoutMs ?? 15_000;
  const { createPaseoClient } = opts.clientFactory
    ? { createPaseoClient: opts.clientFactory }
    : await import("@getpaseo/client");
  const client = createPaseoClient({
    // Always hand the SDK a WebSocket URL: https://host -> wss://host/ws, http://host -> ws://host/ws.
    url: normalizeApiUrl(opts.url),
    password: opts.password,
    clientId: "paseo-scheduler",
    connectTimeoutMs,
    reconnect: { enabled: false },
  });
  try {
    await connectWithDeadline(() => client.connect(), () => client.close(), connectTimeoutMs, "handshake");
  } catch (err: any) {
    throw wrapSdkError(err, opts.password, "handshake");
  }

  const rpc = async <T>(stage: string, fn: () => Promise<T>): Promise<T> => {
    try {
      return await withTimeout(fn(), rpcTimeoutMs, stage);
    } catch (err: any) {
      throw wrapSdkError(err, opts.password, stage);
    }
  };

  return {
    listChatsPage({ cursor, pageSize, includeBackground }) {
      return rpc("rpc:list_chats", async () => {
        const res: any = await client.agents.list({
          includeBackground,
          filter: { includeArchived: false, includeBackground },
          sort: [{ key: "updated_at", direction: "desc" }],
          page: { limit: pageSize, ...(cursor ? { cursor } : {}) },
        } as any);
        return {
          chats: (res.entries ?? []).map((en: any) => normalizeSnapshot(en.agent ?? en)),
          nextCursor: res.pageInfo?.hasMore ? (res.pageInfo.nextCursor ?? null) : null,
        };
      });
    },
    fetchTimeline(chatId, { cursor, limit }) {
      return rpc(`rpc:timeline:${chatId.slice(0, 8)}`, async () => {
        const handle = client.agents.ref(chatId);
        const payload: any = cursor
          ? await handle.timeline.refetch({ direction: "after", cursor, limit, projection: "projected" } as any)
          : await handle.timeline.refetch({ direction: "tail", limit: 1, projection: "projected" } as any);
        const page = normalizeTimelinePayload(payload);
        if (!cursor) page.rows = [];
        return page;
      });
    },
    subscribeChatList(handler) {
      const unsub = client.agents.subscribe((update: any) => {
        try {
          if (update?.kind === "remove" && update.agentId) handler({ kind: "remove", ids: [String(update.agentId)] });
          else if (update?.agent) handler({ kind: "upsert", chats: [normalizeSnapshot(update.agent)] });
        } catch {
          /* never throw into the SDK callback */
        }
      });
      return { ready: Promise.resolve(), unsubscribe: () => { try { unsub(); } catch { /* */ } } };
    },
    subscribeTimeline(chatId, handler) {
      const handle = client.agents.ref(chatId);
      const sub: any = handle.timeline.subscribe((event: any) => {
        try {
          const ev = event?.event ?? event;
          const type = ev?.type ?? ev?.event?.type;
          if (type === "replacement" || type === "rewind") {
            handler({ kind: "reset", endCursor: ev?.epoch ? { epoch: String(ev.epoch), seq: Number(ev.seq ?? 0) } : null });
            return;
          }
          if (type === "error") {
            handler({ kind: "error", message: String(ev?.error ?? ev?.message ?? "timeline error") });
            return;
          }
          if (type === "timeline" || ev?.item) {
            const row = normalizeTimelineEntry({
              item: ev.item ?? ev,
              timestamp: event.timestamp ?? ev.timestamp ?? "",
              seqEnd: event.seq ?? ev.seq ?? 0,
              turnId: ev.turnId,
            });
            const endCursor = event.epoch && event.seq != null ? { epoch: String(event.epoch), seq: Number(event.seq) } : null;
            handler({ kind: "rows", rows: [row], endCursor });
          }
        } catch {
          /* never throw into the SDK callback */
        }
      });
      const ready: Promise<void> = withTimeout(Promise.resolve(sub?.ready ?? undefined), rpcTimeoutMs, `rpc:subscribe:${chatId.slice(0, 8)}`).then(
        () => undefined,
        (err) => {
          try { sub?.(); } catch { /* */ }
          throw err;
        },
      );
      return {
        ready,
        unsubscribe: () => { try { sub?.(); } catch { /* */ } },
      };
    },
    async close() {
      await client.close();
    },
  };
}

export function wrapSdkError(err: any, password: string, stage?: string): Error {
  if (err instanceof TimeoutError) {
    // already stage-labelled; still redact just in case
    if (password && err.message.includes(password)) {
      return new TimeoutError(err.stage, err.timeoutMs);
    }
    return err;
  }
  let msg = String(err?.message ?? err);
  if (password) msg = msg.split(password).join("***");
  const prefix = stage ? `${stage}: ` : "";
  if (err?.name === "DaemonAuthenticationError" || /incorrect password|unauthorized|401/i.test(msg)) {
    return new FatalApiError(`auth: ${msg}`);
  }
  return new Error(`${prefix}${msg}`);
}
