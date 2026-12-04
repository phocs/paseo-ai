// Shared types. Shapes mirror @getpaseo/protocol 0.19.1 (AgentSnapshotPayload, timeline entries)
// but only the fields the scheduler needs; extra fields are ignored.

export type AgentStatus = "initializing" | "idle" | "running" | "error" | "closed";

export interface PendingPermission {
  id: string;
  name?: string;
  kind?: string; // tool | plan | question | mode | other
  title?: string;
  description?: string;
}

/** Normalized view of a Paseo agent ("chat"). */
export interface ChatSnapshot {
  id: string;
  title: string | null;
  status: AgentStatus | string;
  cwd?: string;
  provider?: string;
  createdAt?: string;
  updatedAt: string;
  archivedAt: string | null;
  labels: Record<string, string>;
  parentId: string | null; // from label "paseo.parent-agent-id"
  requiresAttention: boolean;
  attentionReason: "finished" | "error" | "permission" | null;
  attentionTimestamp: string | null;
  pendingPermissions: PendingPermission[];
  lastError: string | null;
}

export interface TimelineCursor {
  epoch: string;
  seq: number;
}

/** Normalized timeline row (AgentTimelineEntryPayload). */
export interface TimelineRow {
  type: string; // user_message | assistant_message | reasoning | tool_call | todo | error | notification | ...
  text: string; // flattened text for message-like items, "" otherwise
  level?: string; // notification level
  timestamp: string;
  seqEnd: number;
  turnId?: string;
}

export interface TimelinePage {
  epoch: string;
  reset: boolean; // epoch changed / history replaced: re-baseline
  staleCursor: boolean;
  gap: boolean;
  endCursor: TimelineCursor | null;
  rows: TimelineRow[];
}

export type EventKind =
  | "mention" // text addressed to us (assistant message, notification, error row)
  | "permission" // approval / question pending
  | "error" // turn failed / agent error
  | "finished" // turn finished on a chat we borrowed
  | "chat_removed";

export type Urgency = "urgent" | "deferred";

export interface SchedulerEvent {
  id: string; // deterministic, used for dedupe
  chatId: string;
  chatTitle: string | null;
  kind: EventKind;
  ts: string;
  text: string;
  reason: string; // why it was forwarded (which addressing rule matched)
  urgency?: Urgency;
  /** Set when this event auto-activates the lease (opt-in trigger); activation point = this seq. */
  activateAtSeq?: number;
}
