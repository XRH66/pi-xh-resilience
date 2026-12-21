// starter-slice1/extensions/xh-resilience/arbiter.ts
// Per-session wake arbiter (Batch 7, section 2): every automatic event (background-task terminal,
// watchdog stall, network resume) enters one queue. The arbiter decides at turn boundaries whether
// to send, what to merge, and keeps <piAgentRoot>/xh-arbiter/<sessionId>.json up to date.
// No imports from other extensions; all Pi access goes through injected deps.

import * as fs from "node:fs";
import * as path from "node:path";

export const WAKE_CUSTOM_TYPE = "xh_bg_wake";
export const RESUME_CUSTOM_TYPE = "xh_net_resume";
export const NOTIFICATION_CUSTOM_TYPE = "background-task-notification";
export const SESSION_ID_PATTERN = /^[A-Za-z0-9_-]{1,128}$/;
export const ARBITER_STATE_DIR = "xh-arbiter";
export const ALERT_RETENTION_MS = 60 * 60 * 1000;
export const OLD_STATE_FILE_MS = 24 * 60 * 60 * 1000;

export interface FileStat {
  size: number;
  mtimeMs: number;
}

export type TaskTerminalStatus = "completed" | "failed" | "killed";
export type PausedReason = null | "ask" | "budget" | "gate";
export type AlertKind = "budget_paused" | "task_stuck";

export interface ArbiterAlert {
  id: string;
  kind: AlertKind;
  taskId: string | null;
  taskName: string | null;
  text: string;
  createdAt: number;
  resolved: boolean;
}

/** One queued wake event persisted in the state file (Batch 8: additive field, existing fields unchanged). */
export interface PersistedPendingItem {
  kind: "terminal" | "stall" | "resume";
  taskId: string | null;
  taskName: string | null;
  status: string | null;
  at: number;
}

export interface ArbiterStateFile {
  sessionId: string;
  queueLength: number;
  paused: PausedReason;
  autoTurns: number;
  maxAutoTurns: number;
  runningBgTasks: number;
  finalSettled: boolean;
  lastSettledAt: number;
  alerts: ArbiterAlert[];
  pending: PersistedPendingItem[];
  updatedAt: number;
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

type TimerHandle = any;

export interface ArbiterDeps {
  now: () => number;
  setTimeout: (fn: () => void, ms: number) => TimerHandle;
  clearTimeout: (handle: TimerHandle) => void;
  sendMessage: (message: any, options: any) => void;
  piAgentRoot: string;
  log?: (message: string) => void;
  /** True while the model is streaming / a run is active (ctx.isIdle() === false). */
  isBusy?: () => boolean;
  getRunningBgTasks?: () => number;
  /** Returns false when the stall event became stale (task ended or produced new output). */
  isStallFresh?: (event: StallEvent) => boolean;
  /** Defaults to the built-in branch scan for a notification followed by an assistant message. */
  taskSeenByModel?: (branch: unknown[], taskId: string) => boolean;
}

export interface Arbiter {
  setContext(ctx: any): void;
  setLimits(limits: { maxAutoTurns: number }): void;
  beforeAgentStart(messageType: string | undefined, ctx: any, branch: unknown[]): void;
  onUserMessage(ctx?: any): void;
  onSettled(event: { aborted?: boolean } | undefined, ctx: any, branch: unknown[]): void;
  onContext(messages: any[]): { messages: any[] } | undefined;
  enqueueTerminal(event: { taskId: string; name: string; status: TaskTerminalStatus; endedAt?: number }): void;
  enqueueStall(event: Omit<StallEvent, "kind">): void;
  enqueueResume(event: Omit<ResumeEvent, "kind">): void;
  pump(ctx: any, branch?: unknown[]): void;
  markWoken(taskId: string): void;
  hasWoken(taskId: string): boolean;
  hasQueuedTerminal(taskId: string): boolean;
  /** Restore only: the queued terminal event has no notification in the branch, so the wake points at this output file. */
  attachTerminalOutput(taskId: string, outputPath: string): void;
  setResumePending(pending: boolean): void;
  addTaskStuckAlert(taskId: string, taskName: string): void;
  resolveTaskStuck(taskId: string): void;
  resolveAlertsForMissingTasks(runningTaskIds: Set<string>): void;
  onActivityChanged(): void;
  /**
   * Session restore: clear transient in-memory state, read this session's state file (old format without
   * pending[] is accepted), restore autoTurns / unresolved alerts / lastSettledAt / paused budget, and seed
   * the queue from persisted pending[]. wokenTaskIds from the branch suppress already-delivered events.
   * Call finalizeRestore(branch) after branch events were enqueued to review and persist.
   */
  restoreFromState(ctx: any, branch: unknown[], wokenTaskIds?: Iterable<string>): void;
  finalizeRestore(branch: unknown[]): void;
  resetForRestore(branch: unknown[]): void;
  shutdown(): void;
  getSnapshot(): ArbiterStateFile | null;
  getQueueLength(): number;
  getAutoTurns(): number;
  getPaused(): PausedReason;
}

export function isValidSessionId(value: unknown): value is string {
  if (typeof value !== "string") return false;
  if (value === "" || value.includes("..") || value.includes("/") || value.includes("\\")) return false;
  return SESSION_ID_PATTERN.test(value);
}

/** 疑似卡住告警正文；名字与 id 相同时只写一次。 */
export function stuckAlertText(name: string, id: string): string {
  if (name === "" || name === id) return "任务「" + id + "」疑似卡住，建议停止";
  if (id === "") return "任务「" + name + "」疑似卡住，建议停止";
  return "任务「" + name + "」（" + id + "）疑似卡住，建议停止";
}

function isRecord(value: unknown): value is Record<string, any> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function firstString(...values: unknown[]): string {
  for (const value of values) {
    if (typeof value === "string" && value.trim() !== "") return value.trim();
  }
  return "";
}

function unrefTimer(timer: TimerHandle): void {
  if (timer && typeof timer === "object" && typeof timer.unref === "function") {
    try {
      timer.unref();
    } catch {
      // Ignore injected timer handles that expose a non-callable unref.
    }
  }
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

// Mirrors xh-suggest's hasPendingAskUser (Batch 5/7 convention; copied, no cross-extension import).
const ASK_USER_ANSWERS_CUSTOM_TYPE = "pi-web.ask.answers";

function isInterventionToolResult(message: any): boolean {
  if (!isRecord(message) || message.role !== "toolResult" || message.isError === true) return false;
  if (!isRecord(message.details)) return false;
  if (message.details.interventionRequired === true) return true;
  if (message.toolName === "ask_user" && isRecord(message.details.ask)) return true;
  return false;
}

/**
 * Pending ask_user (or any interventionRequired tool result): the latest conversation-moving message is
 * that tool result. Passive custom entries are skipped; an ask.answers custom message or any later
 * user/assistant/toolResult message closes the question.
 */
export function hasPendingAskUser(branch: unknown[]): boolean {
  if (!Array.isArray(branch)) return false;
  for (let index = branch.length - 1; index >= 0; index--) {
    const entry = branch[index] as any;
    if (!isRecord(entry)) continue;
    if (entry.type === "custom") continue;
    if (entry.type === "custom_message") {
      if (entry.customType === ASK_USER_ANSWERS_CUSTOM_TYPE) return false;
      continue;
    }
    if (entry.type === "compaction" || entry.type === "branch_summary") return false;
    if (entry.type !== "message" || !isRecord(entry.message)) continue;
    const message = entry.message;
    const role = message.role;
    if (role === "custom") {
      if (message.customType === ASK_USER_ANSWERS_CUSTOM_TYPE) return false;
      continue;
    }
    if (role === "user" || role === "assistant" || role === "toolResult") {
      return role === "toolResult" && isInterventionToolResult(message);
    }
    if (role === "bashExecution" || role === "branchSummary" || role === "compactionSummary") return false;
  }
  return false;
}

function isGateEntry(entry: any): boolean {
  if (!isRecord(entry)) return false;
  if (entry.type === "custom_message" && entry.customType === "orch_settle_gate") return true;
  if (
    entry.type === "message" &&
    isRecord(entry.message) &&
    entry.message.role === "custom" &&
    entry.message.customType === "orch_settle_gate"
  ) {
    return true;
  }
  return false;
}

/**
 * Orchestrator settle gate state from the branch tail (same rule as xh-suggest's isGateRejecting):
 * - latest orch_settle_gate rejection before any orch_task_state reset => rejecting;
 * - orch_task_state.settleRetries > 0 => still in the rejection loop;
 * - unknown orch_task_state shape => conservative true;
 * - new user turn / compaction boundary / reset to 0 => false.
 */
export function isGateRejecting(branch: unknown[]): boolean {
  if (!Array.isArray(branch)) return false;
  for (let index = branch.length - 1; index >= 0; index--) {
    const entry = branch[index] as any;
    if (!isRecord(entry)) continue;
    if (isGateEntry(entry)) return true;
    if (entry.type === "custom" && entry.customType === "orch_task_state") {
      const data = entry.data;
      if (isRecord(data) && typeof data.settleRetries === "number" && Number.isFinite(data.settleRetries)) {
        return data.settleRetries > 0;
      }
      return true;
    }
    if (entry.type === "message" && isRecord(entry.message) && entry.message.role === "user") return false;
    if (entry.type === "compaction") return false;
  }
  return false;
}

function statusPriority(status: TaskTerminalStatus): number {
  if (status === "completed") return 2;
  return 0; // failed / timeout / killed
}

function describeStall(stall: StallEvent): string {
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
      ? " See the notifications above."
      : lostTasks.length === orderedTasks.length && orderedStalls.length === 0
        ? ` No end notification was delivered (service restart), so read the output file${lostTasks.length === 1 ? "" : "s"} directly: ${lostList}.`
        : ` See the notifications above; no end notification was delivered for ${lostList} (service restart), read that output file directly.`;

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

/** Delete state files in <piAgentRoot>/xh-arbiter older than 24h (mtime). Missing dir is fine. */
export function cleanupOldArbiterFiles(
  piAgentRoot: string,
  nowMs: number,
  log?: (message: string) => void,
): void {
  const dir = path.join(piAgentRoot, ARBITER_STATE_DIR);
  let entries: any[];
  try {
    entries = fs.readdirSync(dir, { withFileTypes: true });
  } catch {
    return;
  }
  for (const dirent of entries) {
    if (!dirent || dirent.isFile?.() !== true) continue;
    const name = String(dirent.name ?? "");
    if (!name.endsWith(".json")) continue;
    const full = path.join(dir, name);
    try {
      const stat = fs.statSync(full);
      // Prefer the state file's own updatedAt when present: it is written by the extension clock, while
      // mtime is the filesystem clock (they can differ under an injected test clock). Fall back to mtime.
      let updatedAt = stat.mtimeMs;
      try {
        const parsed = JSON.parse(fs.readFileSync(full, "utf8"));
        if (isRecord(parsed) && typeof parsed.updatedAt === "number" && Number.isFinite(parsed.updatedAt) && parsed.updatedAt > 0) {
          updatedAt = parsed.updatedAt;
        }
      } catch {
        // Unreadable/invalid old file: judge by mtime.
      }
      if (nowMs - updatedAt > OLD_STATE_FILE_MS) {
        fs.unlinkSync(full);
      }
    } catch (err: any) {
      if (err && err.code === "ENOENT") continue;
      try {
        log?.(`[xh-resilience] failed to clean old arbiter state ${full}: ${err instanceof Error ? err.message : String(err)}`);
      } catch {
        // Logging must not escape.
      }
    }
  }
}

/** Rebuild queued events from the state file's pending[] items (only the five persisted fields are available). */
export function parsePersistedPending(rawPending: unknown, nowMs: number): QueuedEvent[] {
  if (!Array.isArray(rawPending)) return [];
  const out: QueuedEvent[] = [];
  for (const raw of rawPending) {
    if (!isRecord(raw)) continue;
    const kind = typeof raw.kind === "string" ? raw.kind.trim().toLowerCase() : "";
    const at = typeof raw.at === "number" && Number.isFinite(raw.at) && raw.at >= 0 ? raw.at : nowMs;
    if (kind === "terminal") {
      const taskId = firstString(raw.taskId);
      if (taskId === "") continue;
      const statusRaw = typeof raw.status === "string" ? raw.status : "";
      out.push({
        kind: "terminal",
        taskId,
        name: firstString(raw.taskName) || taskId,
        status: normalizeTerminalStatus(statusRaw || undefined),
        endedAt: at,
      });
    } else if (kind === "stall") {
      const taskId = firstString(raw.taskId);
      if (taskId === "") continue;
      let minutes = 1;
      const statusRaw = typeof raw.status === "string" ? raw.status : "";
      const m = /^stalled:(\d+(?:\.\d+)?)$/.exec(statusRaw);
      if (m) {
        const value = Number(m[1]);
        if (Number.isFinite(value) && value > 0) minutes = value;
      }
      const thresholdMs = Math.round(minutes * 60_000);
      out.push({
        kind: "stall",
        taskId,
        name: firstString(raw.taskName) || taskId,
        minutes,
        silentMs: thresholdMs,
        thresholdMs,
        outputPath: "",
        detectedAt: at,
        observedStat: null,
        restoredFromState: true,
      });
    } else if (kind === "resume") {
      const statusRaw = typeof raw.status === "string" ? raw.status : "";
      const m = /^resume:(\d+)\/(\d+)$/.exec(statusRaw);
      const attempt = m ? Math.max(1, Math.floor(Number(m[1]))) : 1;
      const max = m ? Math.max(1, Math.floor(Number(m[2]))) : 3;
      const delayMs = attempt === 1 ? 30_000 : attempt === 2 ? 60_000 : 120_000;
      const content = "网络中断后自动续跑（第 " + attempt + "/" + max + " 次）。请从中断处继续，不要重复已完成的步骤。";
      out.push({
        kind: "resume",
        customType: RESUME_CUSTOM_TYPE,
        attempt,
        max,
        delayMs,
        erroredAt: at,
        errorMessage: "",
        content,
        details: { attempt, max, delayMs, erroredAt: at, errorMessage: "" },
      });
    }
  }
  return out;
}

export function createArbiter(deps: ArbiterDeps): Arbiter {
  const log = (message: string): void => {
    try {
      deps.log?.(message);
    } catch {
      // Logging must never throw into Pi's event bus.
    }
  };
  const nowMs = (): number => {
    try {
      const value = deps.now();
      if (typeof value === "number" && Number.isFinite(value)) return value;
    } catch {
      // fall through
    }
    return Date.now();
  };

  let shuttingDown = false;
  let currentCtx: any;
  let sessionId: string | null = null;
  let lastWrittenBody: string | null = null;
  let tmpCounter = 0;

  let queue: QueuedEvent[] = [];
  let paused: PausedReason = null;
  let budgetPaused = false;
  let askPending = false;
  let gatePending = false;
  /** Pause reasons carried over from the previous process's state file until a new turn / user message proves resolved. */
  let restoredAskHold = false;
  let restoredGateHold = false;
  let abortedHold = false;
  let resumePending = false;
  /** A user-initiated turn is in progress (holds automatic sends even if the host still reports idle). */
  let turnActive = false;
  /** An automatic turn we just sent has not settled yet (used only for finalSettled). */
  let autoTurnSent = false;
  let pendingUserTurn = false;
  let pendingSummary: string | null = null;
  // 已注入的摘要：绑定到某条用户消息，之后每次 context 都贴回同一条，保证同一轮多次请求与后续轮次的前缀一致（缓存不断）、模型始终看得到（主控验收修正）。
  const summaryAnchors: Array<{ timestamp: number | null; text: string; summary: string }> = [];
  const MAX_SUMMARY_ANCHORS = 20;
  let autoTurns = 0;
  let limits = { maxAutoTurns: 6 };
  let lastSettledAt = 0;
  let alerts: ArbiterAlert[] = [];
  const resolvedAt = new Map<string, number>();
  const wokenTaskIds = new Set<string>();
  const cleanupTimers = new Set<TimerHandle>();
  let alertSeq = 0;
  /** While restoring from the state file / branch, intermediate writes are skipped and one final snapshot is written. */
  let suppressPersist = false;

  function resolveSessionId(ctxObj: any): string | null {
    try {
      const raw = ctxObj?.sessionManager?.getSessionId?.();
      if (isValidSessionId(raw)) return raw;
    } catch {
      // Ignore malformed context.
    }
    try {
      const raw = ctxObj?.sessionId;
      if (isValidSessionId(raw)) return raw;
    } catch {
      // Ignore.
    }
    return null;
  }

  function setContext(ctx: any): void {
    if (ctx !== undefined && ctx !== null) currentCtx = ctx;
    const next = resolveSessionId(currentCtx);
    if (next !== sessionId) {
      sessionId = next;
      lastWrittenBody = null;
    }
  }

  function stateFilePath(): string | null {
    if (sessionId === null || !isValidSessionId(sessionId)) return null;
    return path.join(deps.piAgentRoot, ARBITER_STATE_DIR, sessionId + ".json");
  }

  function computeFinalSettled(runningBgTasks: number): boolean {
    return (
      !shuttingDown &&
      sessionId !== null &&
      !turnActive &&
      !autoTurnSent &&
      deps.isBusy?.() !== true &&
      runningBgTasks === 0 &&
      queue.length === 0 &&
      paused === null &&
      !resumePending
    );
  }

  function buildSnapshot(includeUpdatedAt: number | null): any {
    const runningBgTasks = Math.max(0, Math.floor(Number(deps.getRunningBgTasks?.() ?? 0) || 0));
    const body = {
      sessionId: sessionId as string,
      queueLength: queue.length,
      paused,
      autoTurns,
      maxAutoTurns: limits.maxAutoTurns,
      runningBgTasks,
      finalSettled: computeFinalSettled(runningBgTasks),
      lastSettledAt,
      alerts: alerts.map((alert) => ({
        id: alert.id,
        kind: alert.kind,
        taskId: alert.taskId,
        taskName: alert.taskName,
        text: alert.text,
        createdAt: alert.createdAt,
        resolved: alert.resolved,
      })),
      pending: queue.map((event): PersistedPendingItem => {
        if (event.kind === "terminal") {
          return { kind: "terminal", taskId: event.taskId, taskName: event.name, status: event.status, at: event.endedAt };
        }
        if (event.kind === "stall") {
          return { kind: "stall", taskId: event.taskId, taskName: event.name, status: "stalled", at: event.detectedAt };
        }
        return {
          kind: "resume",
          taskId: null,
          taskName: null,
          status: "resume:" + event.attempt + "/" + event.max,
          at: event.erroredAt,
        };
      }),
    };
    if (includeUpdatedAt !== null) return { ...body, updatedAt: includeUpdatedAt };
    return body;
  }

  function readPersistedState(): Record<string, any> | null {
    const file = stateFilePath();
    if (file === null) return null;
    try {
      const parsed = JSON.parse(fs.readFileSync(file, "utf8"));
      if (!isRecord(parsed)) return null;
      if (typeof parsed.sessionId === "string" && parsed.sessionId !== sessionId) return null;
      return parsed;
    } catch {
      return null;
    }
  }

  function persist(): void {
    if (suppressPersist) return;
    const file = stateFilePath();
    if (file === null) return;
    let snapshot: any;
    let bodyKey: string;
    try {
      snapshot = buildSnapshot(null);
      bodyKey = JSON.stringify(snapshot);
    } catch {
      return;
    }
    if (bodyKey === lastWrittenBody) return;
    const full = { ...snapshot, updatedAt: nowMs() };
    const dir = path.dirname(file);
    const tmp = path.join(dir, path.basename(file) + "." + process.pid + "." + ++tmpCounter + ".tmp");
    try {
      fs.mkdirSync(dir, { recursive: true });
      fs.writeFileSync(tmp, JSON.stringify(full, null, 2) + "\n", "utf8");
      fs.renameSync(tmp, file);
      lastWrittenBody = bodyKey;
    } catch (err: any) {
      try {
        fs.unlinkSync(tmp);
      } catch {
        // Best-effort cleanup of the temp file.
      }
      log(`[xh-resilience] failed to write arbiter state: ${err instanceof Error ? err.message : String(err)}`);
    }
  }

  function updatePaused(branch: unknown[]): void {
    askPending = hasPendingAskUser(branch) || restoredAskHold;
    gatePending = isGateRejecting(branch) || restoredGateHold;
    if (askPending) paused = "ask";
    else if (budgetPaused) paused = "budget";
    else if (gatePending) paused = "gate";
    else paused = null;
  }

  function scheduleAlertCleanup(): void {
    try {
      let handle: TimerHandle = null;
      handle = deps.setTimeout(() => {
        cleanupTimers.delete(handle);
        purgeResolvedAlerts();
      }, ALERT_RETENTION_MS);
      cleanupTimers.add(handle);
      unrefTimer(handle);
    } catch {
      // A lost timer only means the alert is purged at the next state mutation.
    }
  }

  function resolveAlert(alert: ArbiterAlert): void {
    if (alert.resolved) return;
    alert.resolved = true;
    resolvedAt.set(alert.id, nowMs());
    scheduleAlertCleanup();
  }

  function purgeResolvedAlerts(): boolean {
    const current = nowMs();
    const before = alerts.length;
    alerts = alerts.filter((alert) => {
      if (!alert.resolved) return true;
      const at = resolvedAt.get(alert.id) ?? alert.createdAt;
      return current - at < ALERT_RETENTION_MS;
    });
    if (alerts.length !== before) {
      persist();
      return true;
    }
    return false;
  }

  function newAlertId(kind: AlertKind): string {
    let id = "";
    do {
      alertSeq += 1;
      id = `${kind}-${alertSeq}-${nowMs()}`;
    } while (alerts.some((alert) => alert.id === id));
    return id;
  }

  function ensureBudgetAlert(): void {
    const existing = alerts.find((alert) => alert.kind === "budget_paused" && !alert.resolved);
    if (existing) return;
    const max = limits.maxAutoTurns;
    alerts.push({
      id: newAlertId("budget_paused"),
      kind: "budget_paused",
      taskId: null,
      taskName: null,
      text: `自动唤醒已连续 ${max} 轮，已暂停自动唤醒，等你处理`,
      createdAt: nowMs(),
      resolved: false,
    });
  }

  function recordAutoTurnSent(branch: unknown[]): void {
    autoTurns += 1;
    if (autoTurns >= limits.maxAutoTurns) {
      budgetPaused = true;
      ensureBudgetAlert();
      updatePaused(branch);
    }
  }

  function reviewQueue(branch: unknown[]): void {
    if (queue.length === 0) return;
    const seen = deps.taskSeenByModel ?? taskSeenByModel;
    const kept: QueuedEvent[] = [];
    let changed = false;
    for (const event of queue) {
      if (event.kind === "terminal") {
        if (wokenTaskIds.has(event.taskId)) {
          changed = true;
          continue;
        }
        if (Array.isArray(branch) && seen(branch, event.taskId)) {
          wokenTaskIds.add(event.taskId);
          changed = true;
          continue;
        }
        kept.push(event);
        continue;
      }
      if (event.kind === "stall") {
        if (wokenTaskIds.has(event.taskId)) {
          changed = true;
          continue;
        }
        if (Array.isArray(branch) && seen(branch, event.taskId)) {
          changed = true;
          continue;
        }
        if (deps.isStallFresh && !deps.isStallFresh(event)) {
          changed = true;
          continue;
        }
        kept.push(event);
        continue;
      }
      kept.push(event);
    }
    if (changed) queue = kept;
  }

  function dispatch(branch: unknown[]): void {
    const events = queue.slice();
    const resumeEvt = events.find((event): event is ResumeEvent => event.kind === "resume");
    const others = events.filter((event) => event.kind !== "resume");
    if (resumeEvt) {
      const summary = others.length > 0 ? summarizePendingEvents(others) : null;
      const content = summary ? resumeEvt.content + "\n\n" + summary : resumeEvt.content;
      for (const event of others) {
        if (event.kind === "terminal") wokenTaskIds.add(event.taskId);
      }
      queue = [];
      try {
        deps.sendMessage(
          { customType: resumeEvt.customType, content, display: true, details: resumeEvt.details },
          { triggerTurn: true, deliverAs: "followUp" },
        );
      } catch {
        // A failing send must not take down the arbiter; the attempt was still counted.
      }
      recordAutoTurnSent(branch);
      autoTurnSent = true;
      persist();
      return;
    }
    const composed = composeWakeMessage(events, nowMs());
    for (const task of composed.tasks) wokenTaskIds.add(task.taskId);
    queue = [];
    let sent = false;
    for (let attempt = 0; attempt < 2 && !sent; attempt++) {
      try {
        deps.sendMessage(composed.message, { triggerTurn: true, deliverAs: "followUp" });
        sent = true;
      } catch {
        // Retry once; the ids below are marked either way so a persistent failure cannot loop forever.
      }
    }
    recordAutoTurnSent(branch);
    autoTurnSent = true;
    persist();
  }

  const arbiter: Arbiter = {
    setContext(ctx: any): void {
      setContext(ctx);
    },
    setLimits(next: { maxAutoTurns: number }): void {
      if (isRecord(next) && typeof next.maxAutoTurns === "number" && Number.isFinite(next.maxAutoTurns)) {
        if (limits.maxAutoTurns !== next.maxAutoTurns) {
          limits = { maxAutoTurns: next.maxAutoTurns };
          persist();
        }
      }
    },
    beforeAgentStart(messageType: string | undefined, ctx: any, branch: unknown[]): void {
      setContext(ctx);
      if (messageType === "user") {
        if (!pendingUserTurn) arbiter.onUserMessage(ctx);
        pendingUserTurn = false;
        turnActive = true;
      }
      updatePaused(Array.isArray(branch) ? branch : []);
      persist();
    },
    onUserMessage(ctx?: any): void {
      if (ctx !== undefined && ctx !== null) setContext(ctx);
      pendingUserTurn = true;
      autoTurns = 0;
      budgetPaused = false;
      abortedHold = false;
      resumePending = false;
      askPending = false;
      gatePending = false;
      restoredAskHold = false;
      restoredGateHold = false;
      paused = null;
      for (const alert of alerts) {
        if (alert.kind === "budget_paused" && !alert.resolved) resolveAlert(alert);
      }
      try {
        const branch = (currentCtx as any)?.sessionManager?.getBranch?.() ?? [];
        reviewQueue(Array.isArray(branch) ? branch : []);
      } catch {
        // Review is best effort; never block the user message on it.
      }
      if (queue.length > 0) {
        pendingSummary = summarizePendingEvents(queue.slice());
        for (const event of queue) {
          if (event.kind === "terminal") wokenTaskIds.add(event.taskId);
        }
        queue = [];
      }
      turnActive = true;
      autoTurnSent = false;
      persist();
    },
    onSettled(event: { aborted?: boolean } | undefined, ctx: any, branch: unknown[]): void {
      setContext(ctx);
      lastSettledAt = nowMs();
      turnActive = false;
      autoTurnSent = false;
      pendingUserTurn = false;
      if (event?.aborted === true) abortedHold = true;
      restoredAskHold = false;
      restoredGateHold = false;
      updatePaused(Array.isArray(branch) ? branch : []);
      purgeResolvedAlerts();
      persist();
    },
    onContext(messages: any[]): { messages: any[] } | undefined {
      if (!Array.isArray(messages)) return undefined;
      const userText = (message: any): string => {
        const content = message?.content;
        if (typeof content === "string") return content;
        if (Array.isArray(content)) return content.map((block: any) => (block && typeof block.text === "string" ? block.text : "")).join("");
        return "";
      };
      const userTimestamp = (message: any): number | null =>
        typeof message?.timestamp === "number" && Number.isFinite(message.timestamp) ? message.timestamp : null;
      const appendSummary = (target: any, summary: string): any => {
        const content = target.content;
        let nextContent: any;
        if (typeof content === "string") nextContent = content === "" ? summary : content + "\n\n" + summary;
        else if (Array.isArray(content)) nextContent = [...content, { type: "text", text: summary }];
        else nextContent = summary;
        return { ...target, content: nextContent };
      };
      let next: any[] | null = null;
      if (pendingSummary !== null) {
        const summary = pendingSummary;
        pendingSummary = null;
        let targetIndex = -1;
        for (let i = messages.length - 1; i >= 0; i--) {
          const message = messages[i];
          if (message && typeof message === "object" && message.role === "user") {
            targetIndex = i;
            break;
          }
        }
        if (targetIndex < 0) return { messages: [...messages, { role: "user", content: summary }] };
        summaryAnchors.push({ timestamp: userTimestamp(messages[targetIndex]), text: userText(messages[targetIndex]), summary });
        while (summaryAnchors.length > MAX_SUMMARY_ANCHORS) summaryAnchors.shift();
      }
      if (summaryAnchors.length === 0) return undefined;
      for (let i = 0; i < messages.length; i++) {
        const message = messages[i];
        if (!message || typeof message !== "object" || message.role !== "user") continue;
        const ts = userTimestamp(message);
        const text = userText(message);
        const anchor = summaryAnchors.find((item) => (item.timestamp !== null && ts !== null ? item.timestamp === ts : item.text === text));
        if (!anchor) continue;
        if (next === null) next = messages.slice();
        next[i] = appendSummary(message, anchor.summary);
      }
      return next === null ? undefined : { messages: next };
    },
    enqueueTerminal(event: { taskId: string; name: string; status: TaskTerminalStatus; endedAt?: number }): void {
      if (!isRecord(event)) return;
      const taskId = firstString(event.taskId);
      if (taskId === "" || wokenTaskIds.has(taskId)) return;
      const endedAt = typeof event.endedAt === "number" && Number.isFinite(event.endedAt) ? event.endedAt : nowMs();
      queue = queue.filter((queued) => !((queued.kind === "terminal" || queued.kind === "stall") && queued.taskId === taskId));
      queue.push({
        kind: "terminal",
        taskId,
        name: firstString(event.name) || taskId,
        status: normalizeTerminalStatus(event.status),
        endedAt,
      });
      persist();
    },
    enqueueStall(event: Omit<StallEvent, "kind">): void {
      if (!isRecord(event)) return;
      const taskId = firstString(event.taskId);
      if (taskId === "" || wokenTaskIds.has(taskId)) return;
      if (queue.some((queued) => queued.kind === "terminal" && queued.taskId === taskId)) return;
      queue = queue.filter((queued) => !(queued.kind === "stall" && queued.taskId === taskId));
      queue.push({
        kind: "stall",
        taskId,
        name: firstString(event.name) || taskId,
        minutes: typeof event.minutes === "number" && Number.isFinite(event.minutes) ? event.minutes : 1,
        silentMs: typeof event.silentMs === "number" && Number.isFinite(event.silentMs) ? event.silentMs : 0,
        thresholdMs: typeof event.thresholdMs === "number" && Number.isFinite(event.thresholdMs) ? event.thresholdMs : 0,
        outputPath: typeof event.outputPath === "string" ? event.outputPath : "",
        detectedAt: typeof event.detectedAt === "number" && Number.isFinite(event.detectedAt) ? event.detectedAt : nowMs(),
        observedStat: event.observedStat ?? null,
        ...(event.restoredFromState === true ? { restoredFromState: true } : {}),
      });
      persist();
    },
    enqueueResume(event: Omit<ResumeEvent, "kind">): void {
      if (!isRecord(event)) return;
      queue = queue.filter((queued) => queued.kind !== "resume");
      queue.push({
        kind: "resume",
        customType: typeof event.customType === "string" && event.customType !== "" ? event.customType : RESUME_CUSTOM_TYPE,
        attempt: event.attempt,
        max: event.max,
        delayMs: event.delayMs,
        erroredAt: event.erroredAt,
        errorMessage: event.errorMessage,
        content: String(event.content ?? ""),
        details: isRecord(event.details) ? event.details : {},
      });
      persist();
    },
    pump(ctx: any, branchArg?: unknown[]): void {
      if (ctx !== undefined && ctx !== null) setContext(ctx);
      const branch = Array.isArray(branchArg) ? branchArg : [];
      updatePaused(branch);
      purgeResolvedAlerts();
      reviewQueue(branch);
      if (shuttingDown) {
        persist();
        return;
      }
      if (queue.length === 0) {
        persist();
        return;
      }
      if (abortedHold || askPending || gatePending || resumePending || turnActive || deps.isBusy?.() === true) {
        persist();
        return;
      }
      if (budgetPaused) {
        updatePaused(branch);
        persist();
        return;
      }
      if (autoTurns >= limits.maxAutoTurns) {
        budgetPaused = true;
        ensureBudgetAlert();
        updatePaused(branch);
        persist();
        return;
      }
      dispatch(branch);
    },
    markWoken(taskId: string): void {
      if (typeof taskId === "string" && taskId !== "") wokenTaskIds.add(taskId);
    },
    hasWoken(taskId: string): boolean {
      return wokenTaskIds.has(taskId);
    },
    hasQueuedTerminal(taskId: string): boolean {
      return queue.some((event) => event.kind === "terminal" && event.taskId === taskId);
    },
    attachTerminalOutput(taskId: string, outputPath: string): void {
      const id = firstString(taskId);
      const file = firstString(outputPath);
      if (id === "" || file === "") return;
      for (const event of queue) {
        if (event.kind === "terminal" && event.taskId === id) event.outputPath = file;
      }
    },
    setResumePending(pending: boolean): void {
      const next = pending === true;
      if (resumePending === next) return;
      resumePending = next;
      persist();
    },
    addTaskStuckAlert(taskId: string, taskName: string): void {
      const id = firstString(taskId);
      if (id === "") return;
      const name = firstString(taskName) || id;
      const existing = alerts.find((alert) => alert.kind === "task_stuck" && alert.taskId === id && !alert.resolved);
      if (existing) {
        persist();
        return;
      }
      alerts.push({
        id: newAlertId("task_stuck"),
        kind: "task_stuck",
        taskId: id,
        taskName: name,
        text: stuckAlertText(name, id),
        createdAt: nowMs(),
        resolved: false,
      });
      persist();
    },
    resolveTaskStuck(taskId: string): void {
      let changed = false;
      for (const alert of alerts) {
        if (alert.kind === "task_stuck" && alert.taskId === taskId && !alert.resolved) {
          resolveAlert(alert);
          changed = true;
        }
      }
      if (changed) persist();
    },
    resolveAlertsForMissingTasks(runningTaskIds: Set<string>): void {
      let changed = false;
      for (const alert of alerts) {
        if (alert.kind === "task_stuck" && alert.taskId !== null && !alert.resolved && !runningTaskIds.has(alert.taskId)) {
          resolveAlert(alert);
          changed = true;
        }
      }
      if (changed) persist();
    },
    onActivityChanged(): void {
      persist();
    },
    restoreFromState(ctx: any, branch: unknown[], wokenIds?: Iterable<string>): void {
      setContext(ctx);
      shuttingDown = false;
      suppressPersist = true;
      queue = [];
      wokenTaskIds.clear();
      if (wokenIds) {
        for (const id of wokenIds) {
          if (typeof id === "string" && id !== "") wokenTaskIds.add(id);
        }
      }
      pendingSummary = null;
      summaryAnchors.length = 0;
      pendingUserTurn = false;
      turnActive = false;
      autoTurnSent = false;
      abortedHold = false;
      resumePending = false;
      askPending = false;
      gatePending = false;
      restoredAskHold = false;
      restoredGateHold = false;
      autoTurns = 0;
      budgetPaused = false;
      alerts = [];
      resolvedAt.clear();
      lastSettledAt = 0;
      lastWrittenBody = null;
      const raw = readPersistedState();
      if (raw) {
        if (typeof raw.lastSettledAt === "number" && Number.isFinite(raw.lastSettledAt) && raw.lastSettledAt >= 0) {
          lastSettledAt = raw.lastSettledAt;
        }
        if (typeof raw.autoTurns === "number" && Number.isFinite(raw.autoTurns) && raw.autoTurns >= 0) {
          autoTurns = Math.floor(raw.autoTurns);
        }
        if (Array.isArray(raw.alerts)) {
          for (const item of raw.alerts) {
            if (!isRecord(item)) continue;
            if (item.resolved !== false) continue; // only unresolved alerts are restored
            const kind: AlertKind | null = item.kind === "budget_paused" ? "budget_paused" : item.kind === "task_stuck" ? "task_stuck" : null;
            if (kind === null) continue;
            const id = firstString(item.id);
            if (id === "" || alerts.some((alert) => alert.id === id)) continue;
            const taskId = typeof item.taskId === "string" && item.taskId !== "" ? item.taskId : null;
            const taskName = typeof item.taskName === "string" && item.taskName !== "" ? item.taskName : null;
            const fallbackText =
              kind === "budget_paused"
                ? "自动唤醒已连续 " + limits.maxAutoTurns + " 轮，已暂停自动唤醒，等你处理"
                : stuckAlertText(taskName ?? taskId ?? "", taskId ?? "");
            const text = typeof item.text === "string" && item.text !== "" ? item.text : fallbackText;
            const createdAt =
              typeof item.createdAt === "number" && Number.isFinite(item.createdAt) && item.createdAt >= 0 ? item.createdAt : nowMs();
            alerts.push({ id, kind, taskId, taskName, text, createdAt, resolved: false });
          }
        }
        if (raw.paused === "budget") budgetPaused = true;
        if (raw.paused === "ask") restoredAskHold = true;
        if (raw.paused === "gate") restoredGateHold = true;
        if (autoTurns >= limits.maxAutoTurns) budgetPaused = true;
        if (alerts.some((alert) => alert.kind === "budget_paused" && !alert.resolved)) budgetPaused = true;
        const events = parsePersistedPending(raw.pending, nowMs());
        for (const event of events) {
          if (event.kind === "terminal") {
            arbiter.enqueueTerminal({ taskId: event.taskId, name: event.name, status: event.status, endedAt: event.endedAt });
          } else if (event.kind === "stall") {
            arbiter.enqueueStall({
              taskId: event.taskId,
              name: event.name,
              minutes: event.minutes,
              silentMs: event.silentMs,
              thresholdMs: event.thresholdMs,
              outputPath: event.outputPath,
              detectedAt: event.detectedAt,
              observedStat: event.observedStat,
              restoredFromState: true,
            });
          } else {
            arbiter.enqueueResume({
              customType: event.customType,
              attempt: event.attempt,
              max: event.max,
              delayMs: event.delayMs,
              erroredAt: event.erroredAt,
              errorMessage: event.errorMessage,
              content: event.content,
              details: event.details,
            });
          }
        }
      }
      updatePaused(Array.isArray(branch) ? branch : []);
    },
    finalizeRestore(branch: unknown[]): void {
      updatePaused(Array.isArray(branch) ? branch : []);
      reviewQueue(Array.isArray(branch) ? branch : []);
      suppressPersist = false;
      persist();
    },
    resetForRestore(branch: unknown[]): void {
      shuttingDown = false;
      suppressPersist = false;
      queue = [];
      wokenTaskIds.clear();
      pendingSummary = null;
      summaryAnchors.length = 0;
      pendingUserTurn = false;
      turnActive = false;
      autoTurnSent = false;
      abortedHold = false;
      resumePending = false;
      askPending = false;
      gatePending = false;
      restoredAskHold = false;
      restoredGateHold = false;
      updatePaused(Array.isArray(branch) ? branch : []);
      persist();
    },
    shutdown(): void {
      shuttingDown = true;
      for (const handle of [...cleanupTimers]) {
        try {
          deps.clearTimeout(handle);
        } catch {
          // Ignore injected timer handles that fail to clear.
        }
        cleanupTimers.delete(handle);
      }
      persist();
    },
    getSnapshot(): ArbiterStateFile | null {
      if (sessionId === null) return null;
      return buildSnapshot(nowMs());
    },
    getQueueLength(): number {
      return queue.length;
    },
    getAutoTurns(): number {
      return autoTurns;
    },
    getPaused(): PausedReason {
      return paused;
    },
  };
  return arbiter;
}
