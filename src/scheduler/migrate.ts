import { copyFileSync, existsSync, mkdirSync } from "node:fs";
import { join } from "node:path";
import { BORROWER, LeaseBook, OWNER, type Lease } from "./leases.ts";
import { Registry } from "./registry.ts";

export interface MigrateOptions {
  /** state dir of the old paseo-scheduler (read only). */
  fromStateDir: string;
  /** paseo-ai state dir to write (registry.json v2 + leases.json). */
  toStateDir: string;
  /** chats paseo-agent had borrowed in that session (full or short ids). */
  borrowed: string[];
  borrowedAt: string;
  releasedAt: string;
  reason: string;
  releaseCause?: string;
  now?: string;
}

/**
 * Convert an old mine/other registry (v1) into the lease model: every chat -> owner "user";
 * the listed chats get a historical, already-released lease.
 */
export function migrateFromScheduler(o: MigrateOptions): { registry: Registry; leases: LeaseBook; unresolved: string[] } {
  const src = join(o.fromStateDir, "registry.json");
  if (!existsSync(src)) throw new Error(`no registry at ${src}`);
  mkdirSync(o.toStateDir, { recursive: true });
  const dst = join(o.toStateDir, "registry.json");
  copyFileSync(src, dst); // read-only use of the source
  const registry = Registry.load(dst); // v1 -> v2 defaults (owner user, not borrowed)
  const leases = new LeaseBook(join(o.toStateDir, "leases.json"));
  const unresolved: string[] = [];
  for (const raw of o.borrowed) {
    const id = registry.resolveId(raw);
    if (!id) { unresolved.push(raw); continue; }
    const lease: Lease = {
      chatId: id,
      owner: OWNER,
      borrowedBy: null,
      borrowedAt: o.borrowedAt,
      contextWindow: null,
      contextCursor: null,
      activatedAt: null,
      activationCursor: null,
      activationReason: null,
      autoActivate: { onMention: false, onOwnPromptFinish: false },
      releasedAt: o.releasedAt,
      reason: o.reason,
      task: null,
      releaseCause: o.releaseCause ?? "session-closed",
    };
    leases.put(lease, o.now);
  }
  registry.applyLeases(leases.read());
  registry.save(o.now);
  return { registry, leases, unresolved };
}

export { BORROWER };
