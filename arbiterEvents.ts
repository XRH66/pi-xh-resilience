// starter-slice1/extensions/xh-resilience/arbiterEvents.ts
// The events that can wake the model on their own (task ended, task silent, network resume), and the text sent for
// them. Pure functions; the queue itself is in arbiter.ts.

import { isPlainRecord as isRecord } from "./extensionSettings.ts";

export const WAKE_CUSTOM_TYPE = "xh_bg_wake";
export const RESUME_CUSTOM_TYPE = "xh_net_resume";
export const NOTIFICATION_CUSTOM_TYPE = "background-task-notification";
export interface FileStat {
  size: number;
  mtimeMs: number;
}

export type TaskTerminalStatus = "completed" | "failed" | "killed";
export interface ResumeWait {
  attempt: number;
  max: number;
  delayMs: number;
  erroredAt: number;
  dueAt: number;
}

export interface TerminalEvent {
  kind: "terminal";
  taskId: string;
  name: string;
  status: TaskTerminalStatus;
  endedAt: number;
  /** Set only after restore when the task's end notification never reached the branch (e.g. service restart). */
  outputPath?: string;
}

export interface StallEvent {
  kind: "stall";
  taskId: string;
  name: string;
  minutes: number;
  silentMs: number;
  thresholdMs: number;
  outputPath: string;
  detectedAt: number;
  /** Snapshot the watchdog observed when it decided the task was stalled (internal, not written to details). */
  observedStat?: FileStat | null;
  /** Rebuilt from the state file's pending[] after restart: only the fields in PersistedPendingItem survived. */
  restoredFromState?: boolean;
}

export interface ResumeEvent {
  kind: "resume";
  customType: string;
  attempt: number;
  max: number;
  delayMs: number;
  erroredAt: number;
  errorMessage: string;
  content: string;
  details: Record<string, unknown>;
}

export type QueuedEvent = TerminalEvent | StallEvent | ResumeEvent;
export function firstString(...values: unknown[]): string {
  for (const value of values) {
    if (typeof value === "string" && value.trim() !== "") return value.trim();
  }
  return "";
}

export function normalizeTerminalStatus(raw: string | undefined): TaskTerminalStatus {
  if (raw === "completed" || raw === "failed" || raw === "killed") return raw;
  if (raw === "cancelled" || raw === "canceled") return "killed";
  return "failed";
}

export function extractNotificationTaskId(details: unknown, content?: unknown): string {
  if (isRecord(details)) {
    const task = isRecord(details.task) ? details.task : details;
    const id = firstString(task.id, task.taskId, details.id);
    if (id !== "") return id;
  }
  if (typeof content === "string") {
    const match = /<task-id>\s*([^<\s]+)\s*<\/task-id>/.exec(content);
    if (match && match[1]) return match[1].trim();
  }
  return "";
}

/** Latest persisted notification entry for taskId followed by an assistant message => already seen. */
export function taskSeenByModel(branch: unknown[], taskId: string): boolean {
  if (!Array.isArray(branch) || taskId === "") return false;
  let lastNotification = -1;
  for (let i = 0; i < branch.length; i++) {
    const entry = branch[i] as any;
    if (!entry) continue;
    const isNotification =
      (entry.type === "custom_message" && entry.customType === NOTIFICATION_CUSTOM_TYPE) ||
      (entry.type === "message" && entry.message?.role === "custom" && entry.message?.customType === NOTIFICATION_CUSTOM_TYPE);
    if (isNotification) {
      const id = extractNotificationTaskId(entry.details ?? entry.message?.details, entry.content ?? entry.message?.content);
      if (id === taskId) lastNotification = i;
    }
  }
  if (lastNotification < 0) return false;
  for (let i = lastNotification + 1; i < branch.length; i++) {
    const entry = branch[i] as any;
    if (entry?.type === "message" && entry.message?.role === "assistant") return true;
  }
  return false;
}

export function statusPriority(status: TaskTerminalStatus): number {
  if (status === "completed") return 2;
  return 0; // failed / timeout / killed
}

export function describeStall(stall: StallEvent): string {
  return `${stall.name} (no output for ${stall.minutes}m, may be stuck)`;
}

/** One-line English summary appended only to request context or merged into the resume message. */
export function summarizePendingEvents(events: QueuedEvent[]): string {
  const terminals = events.filter((event): event is TerminalEvent => event.kind === "terminal");
  const stalls = events.filter((event): event is StallEvent => event.kind === "stall");
  const hasResume = events.some((event) => event.kind === "resume");
  const failed = terminals.filter((event) => event.status !== "completed");
  const completed = terminals.filter((event) => event.status === "completed");
  const parts: string[] = [];
  if (failed.length > 0) {
    const names = failed.map((event) => `${event.name} (${event.status})`).join(", ");
    parts.push(`${failed.length} background task${failed.length === 1 ? "" : "s"} failed or stopped: ${names}`);
  }
  if (stalls.length > 0) {
    const names = stalls.map((event) => `${event.name} (no output for ${event.minutes}m)`).join(", ");
    parts.push(`${stalls.length} task${stalls.length === 1 ? "" : "s"} may be stalled: ${names}`);
  }
  if (completed.length > 0) {
    const names = completed.map((event) => event.name).join(", ");
    parts.push(`${completed.length} background task${completed.length === 1 ? "" : "s"} completed: ${names}`);
  }
  if (hasResume) parts.push("1 pending automatic resume");
  if (parts.length === 0) parts.push("no pending events");
  return `[XH_PENDING_EVENTS] Pending background events from while you were away: ${parts.join("; ")}. Handle them before continuing.`;
}

export function composeWakeMessage(events: QueuedEvent[], nowMs: number): { message: any; tasks: TerminalEvent[]; stalls: StallEvent[] } {
  const allTasks = events.filter((event): event is TerminalEvent => event.kind === "terminal");
  const allStalls = events.filter((event): event is StallEvent => event.kind === "stall");
  const orderedTasks = allTasks
    .map((event, index) => ({ event, index }))
    .sort((a, b) => statusPriority(a.event.status) - statusPriority(b.event.status) || a.index - b.index)
    .map((item) => item.event);
  const orderedStalls = allStalls.slice();
  const failedTasks = orderedTasks.filter((task) => task.status !== "completed");
  const completedTasks = orderedTasks.filter((task) => task.status === "completed");
  const lostTasks = orderedTasks.filter((task) => typeof task.outputPath === "string" && task.outputPath !== "");
  const lostList = lostTasks.map((task) => `${task.name}: ${task.outputPath}`).join(", ");
  const tail =
    lostTasks.length === 0
      ? orderedTasks.length === 0
        ? " Check its output with bg_logs; stop it with bg_kill if it is stuck."
        : " See the notifications above."
      : lostTasks.length === orderedTasks.length && orderedStalls.length === 0
        ? ` No end notification was delivered (service restart or session reload), so read the output file${lostTasks.length === 1 ? "" : "s"} directly: ${lostList}.`
        : ` See the notifications above; no end notification was delivered for ${lostList} (service restart or session reload), read that output file directly.`;

  let content: string;
  if (orderedStalls.length === 0) {
    const count = orderedTasks.length;
    const summary = orderedTasks.map((task) => `${task.name} (${task.status})`).join(", ");
    content = `[XH_BG_WAKE] ${count} ${count === 1 ? "background task finished" : "background tasks finished"}: ${summary}.${tail}`;
  } else if (orderedTasks.length === 0) {
    const count = orderedStalls.length;
    content = `[XH_BG_WAKE] ${count} background task${count === 1 ? "" : "s"} may be stalled: ${orderedStalls.map(describeStall).join(", ")}.${tail}`;
  } else {
    const count = orderedTasks.length;
    const descriptions = [
      ...failedTasks.map((task) => `${task.name} (${task.status})`),
      ...orderedStalls.map(describeStall),
      ...completedTasks.map((task) => `${task.name} (${task.status})`),
    ];
    content = `[XH_BG_WAKE] ${count} background task${count === 1 ? "" : "s"} finished, ${orderedStalls.length} may be stalled: ${descriptions.join(", ")}.${tail}`;
  }

  let earliest: number | null = null;
  for (const event of events) {
    const at = event.kind === "terminal" ? event.endedAt : event.kind === "stall" ? event.detectedAt : null;
    if (typeof at === "number" && Number.isFinite(at) && (earliest === null || at < earliest)) earliest = at;
  }
  const coalescedMs = earliest === null ? 0 : Math.max(0, Math.round(nowMs - earliest));
  const details = {
    tasks: orderedTasks.map((task) => ({ id: task.taskId, name: task.name, status: task.status })),
    stalls: orderedStalls.map((stall) => ({
      taskId: stall.taskId,
      name: stall.name,
      minutes: stall.minutes,
      silentMs: stall.silentMs,
      thresholdMs: stall.thresholdMs,
      outputPath: stall.outputPath,
    })),
    coalescedMs,
  };
  const message = { customType: WAKE_CUSTOM_TYPE, content, display: true, details };
  return { message, tasks: orderedTasks, stalls: orderedStalls };
}
