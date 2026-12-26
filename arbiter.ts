// starter-slice1/extensions/xh-resilience/arbiter.ts
// Per-session wake arbiter: every automatic event (background-task terminal,
// watchdog stall, resume after a model error) enters one queue. The arbiter decides at turn boundaries whether
// to send, what to merge, and keeps <piAgentRoot>/xh-arbiter/<sessionId>.json up to date.
// No imports from other extensions; all Pi access goes through injected deps.

import * as fs from "node:fs";
import * as path from "node:path";
import {
  composeWakeMessage,
  firstString,
  normalizeTerminalStatus,
  RESUME_CUSTOM_TYPE,
  summarizePendingEvents,
  taskSeenByModel,
  type QueuedEvent,
  type ResumeEvent,
  type ResumeWait,
  type StallEvent,
  type TaskTerminalStatus,
} from "./arbiterEvents.ts";
import {
  ARBITER_STATE_DIR,
  isValidSessionId,
  parsePersistedPending,
  type AlertKind,
  type ArbiterAlert,
  type ArbiterStateFile,
  type PausedReason,
  type PersistedPendingItem,
} from "./arbiterStateFile.ts";
import { isPlainRecord as isRecord } from "./extensionSettings.ts";
import { madeProgressSinceWake } from "./progress.ts";
import { hasPendingAskUser, isGateRejecting } from "./sessionHold.ts";

export const ALERT_RETENTION_MS = 60 * 60 * 1000;
/** How long a user input may hold automatic sends while no run has started yet (input hooks, auth check). */
export const INPUT_HOLD_MS = 60_000;
/** Turns with progress start the count again, but in total no more than this many times the limit. */
export const TOTAL_TURNS_FACTOR = 10;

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
  /** Returns true when a message was sent. */
  pump(ctx: any, branch?: unknown[]): boolean;
  hasWoken(taskId: string): boolean;
  hasQueuedTerminal(taskId: string): boolean;
  /** Restore only: the queued terminal event has no notification in the branch, so the wake points at this output file. */
  attachTerminalOutput(taskId: string, outputPath: string): void;
  setResumePending(pending: boolean, wait?: ResumeWait): void;
  /** Removes a resume that already left its delay but is still queued; true when there was one. */
  dropQueuedResume(): boolean;
  /** Restore only: the resume the previous process was still holding, handed over once. */
  takeRestoredResume(): ResumeWait | null;
  addResumeStoppedAlert(text: string): void;
  resolveResumeStopped(): void;
  addTaskStuckAlert(taskId: string, taskName: string): void;
  resolveTaskStuck(taskId: string): void;
  onActivityChanged(): void;
  /**
   * Session restore: clear transient in-memory state, read this session's state file (old format without
   * pending[] is accepted), restore autoTurns / unresolved alerts / lastSettledAt / paused budget, and seed
   * the queue from persisted pending[]. wokenTaskIds from the branch suppress already-delivered events.
   * Call finalizeRestore(branch) after branch events were enqueued to review and persist.
   */
  restoreFromState(ctx: any, branch: unknown[], wokenTaskIds?: Iterable<string>): void;
  finalizeRestore(branch: unknown[]): void;
  shutdown(): void;
  getQueueLength(): number;
  getPaused(): PausedReason;
}

/** 疑似卡住告警正文；名字与 id 相同时只写一次。 */
export function stuckAlertText(name: string, id: string): string {
  if (name === "" || name === id) return "任务「" + id + "」疑似卡住，建议停止";
  if (id === "") return "任务「" + name + "」疑似卡住，建议停止";
  return "任务「" + name + "」（" + id + "）疑似卡住，建议停止";
}

export function unrefTimer(timer: TimerHandle): void {
  if (timer && typeof timer === "object" && typeof timer.unref === "function") {
    try {
      timer.unref();
    } catch {
      // Ignore injected timer handles that expose a non-callable unref.
    }
  }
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
  let resumeWait: ResumeWait | null = null;
  let restoredResume: ResumeWait | null = null;
  let inputHoldTimer: TimerHandle = null;
  /** A user-initiated turn is in progress (holds automatic sends even if the host still reports idle). */
  let turnActive = false;
  /** An automatic turn we just sent has not settled yet (used only for finalSettled). */
  let autoTurnSent = false;
  let pendingUserTurn = false;
  let pendingSummary: string | null = null;
  // 已注入的摘要：绑定到某条用户消息，之后每次 context 都贴回同一条，保证同一轮多次请求与后续轮次的前缀一致（缓存不断）、模型始终看得到（主控验收修正）。
  const summaryAnchors: Array<{ timestamp: number | null; text: string; summary: string }> = [];
  const MAX_SUMMARY_ANCHORS = 20;
  /** Automatic turns in a row without progress, and all of them, since the last user message. */
  let autoTurns = 0;
  let autoTurnsTotal = 0;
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
      !resumePending &&
      // Stopped on an error that nothing will retry: not a completed session.
      !alerts.some((alert) => alert.kind === "resume_stopped" && !alert.resolved)
    );
  }

  function buildSnapshot(): Omit<ArbiterStateFile, "updatedAt"> {
    const runningBgTasks = Math.max(0, Math.floor(Number(deps.getRunningBgTasks?.() ?? 0) || 0));
    const body = {
      sessionId: sessionId as string,
      queueLength: queue.length,
      paused,
      autoTurns,
      autoTurnsTotal,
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
          return { kind: "stall", taskId: event.taskId, taskName: event.name, status: "stalled:" + event.minutes, at: event.detectedAt };
        }
        return {
          kind: "resume",
          taskId: null,
          taskName: null,
          status: "resume:" + event.attempt + "/" + event.max,
          at: event.erroredAt,
        };
      }),
      ...(resumeWait ? { resumeWait } : {}),
      ownerPid: process.pid,
    };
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
      snapshot = buildSnapshot();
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

  function budgetAlertText(): string {
    return autoTurns >= limits.maxAutoTurns
      ? `自动唤醒连续 ${autoTurns} 轮没有进展，已暂停，等你处理`
      : `自动唤醒已累计 ${autoTurnsTotal} 轮，已暂停，等你处理`;
  }

  function ensureBudgetAlert(): void {
    const existing = alerts.find((alert) => alert.kind === "budget_paused" && !alert.resolved);
    if (existing) return;
    alerts.push({
      id: newAlertId("budget_paused"),
      kind: "budget_paused",
      taskId: null,
      taskName: null,
      text: budgetAlertText(),
      createdAt: nowMs(),
      resolved: false,
    });
  }

  function recordAutoTurnSent(): void {
    autoTurns += 1;
    autoTurnsTotal += 1;
  }

  function clearInputHold(): void {
    if (inputHoldTimer === null) return;
    try {
      deps.clearTimeout(inputHoldTimer);
    } catch {
      // Ignore injected timer handles that fail to clear.
    }
    inputHoldTimer = null;
  }

  // The input never became a run (no model, no key, handled elsewhere): stop holding automatic sends.
  function releaseInputHold(): void {
    inputHoldTimer = null;
    try {
      if (shuttingDown || deps.isBusy?.() === true) return;
      turnActive = false;
      pendingUserTurn = false;
      const branch = currentCtx?.sessionManager?.getBranch?.();
      arbiter.pump(currentCtx, Array.isArray(branch) ? branch : []);
    } catch (err: any) {
      log(`[xh-resilience] failed to resume automatic wake-ups: ${err instanceof Error ? err.message : String(err)}`);
    }
  }

  function reviewQueue(branch: unknown[]): void {
    if (queue.length === 0) return;
    const seen = taskSeenByModel;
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

  function dispatch(): void {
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
      recordAutoTurnSent();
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
    recordAutoTurnSent();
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
      clearInputHold();
      updatePaused(Array.isArray(branch) ? branch : []);
      persist();
    },
    onUserMessage(ctx?: any): void {
      if (ctx !== undefined && ctx !== null) setContext(ctx);
      pendingUserTurn = true;
      autoTurns = 0;
      autoTurnsTotal = 0;
      budgetPaused = false;
      abortedHold = false;
      resumePending = false;
      resumeWait = null;
      askPending = false;
      gatePending = false;
      restoredAskHold = false;
      restoredGateHold = false;
      paused = null;
      for (const alert of alerts) {
        if (alert.kind !== "task_stuck" && !alert.resolved) resolveAlert(alert);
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
      clearInputHold();
      try {
        inputHoldTimer = deps.setTimeout(releaseInputHold, INPUT_HOLD_MS);
        unrefTimer(inputHoldTimer);
      } catch {
        inputHoldTimer = null;
      }
      persist();
    },
    onSettled(event: { aborted?: boolean } | undefined, ctx: any, branch: unknown[]): void {
      setContext(ctx);
      clearInputHold();
      lastSettledAt = nowMs();
      turnActive = false;
      autoTurnSent = false;
      pendingUserTurn = false;
      if (event?.aborted === true) abortedHold = true;
      if (autoTurns > 0 && madeProgressSinceWake(Array.isArray(branch) ? branch : [])) autoTurns = 0;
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
    pump(ctx: any, branchArg?: unknown[]): boolean {
      if (ctx !== undefined && ctx !== null) setContext(ctx);
      const branch = Array.isArray(branchArg) ? branchArg : [];
      updatePaused(branch);
      purgeResolvedAlerts();
      reviewQueue(branch);
      if (shuttingDown) {
        persist();
        return false;
      }
      if (queue.length === 0) {
        persist();
        return false;
      }
      if (abortedHold || askPending || gatePending || resumePending || turnActive || deps.isBusy?.() === true) {
        persist();
        return false;
      }
      if (budgetPaused) {
        updatePaused(branch);
        persist();
        return false;
      }
      if (autoTurns >= limits.maxAutoTurns || autoTurnsTotal >= limits.maxAutoTurns * TOTAL_TURNS_FACTOR) {
        budgetPaused = true;
        ensureBudgetAlert();
        updatePaused(branch);
        persist();
        return false;
      }
      dispatch();
      return true;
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
    setResumePending(pending: boolean, wait?: ResumeWait): void {
      const next = pending === true;
      const nextWait = next ? (wait ?? resumeWait) : null;
      if (resumePending === next && resumeWait === nextWait) return;
      resumePending = next;
      resumeWait = nextWait;
      persist();
    },
    dropQueuedResume(): boolean {
      const before = queue.length;
      queue = queue.filter((queued) => queued.kind !== "resume");
      if (queue.length === before) return false;
      persist();
      return true;
    },
    takeRestoredResume(): ResumeWait | null {
      const wait = restoredResume;
      restoredResume = null;
      return wait;
    },
    addResumeStoppedAlert(text: string): void {
      if (alerts.some((alert) => alert.kind === "resume_stopped" && !alert.resolved)) return;
      alerts.push({ id: newAlertId("resume_stopped"), kind: "resume_stopped", taskId: null, taskName: null, text, createdAt: nowMs(), resolved: false });
      persist();
    },
    resolveResumeStopped(): void {
      let changed = false;
      for (const alert of alerts) {
        if (alert.kind === "resume_stopped" && !alert.resolved) {
          resolveAlert(alert);
          changed = true;
        }
      }
      if (changed) persist();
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
      resumeWait = null;
      restoredResume = null;
      clearInputHold();
      askPending = false;
      gatePending = false;
      restoredAskHold = false;
      restoredGateHold = false;
      autoTurns = 0;
      autoTurnsTotal = 0;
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
        // Files written before this field existed only have the first count.
        autoTurnsTotal = Number.isFinite(raw.autoTurnsTotal) ? Math.max(autoTurns, Math.floor(raw.autoTurnsTotal)) : autoTurns;
        if (Array.isArray(raw.alerts)) {
          for (const item of raw.alerts) {
            if (!isRecord(item)) continue;
            if (item.resolved !== false) continue; // only unresolved alerts are restored
            const kind: AlertKind | null =
              item.kind === "budget_paused" || item.kind === "task_stuck" || item.kind === "resume_stopped" ? item.kind : null;
            if (kind === null) continue;
            const id = firstString(item.id);
            if (id === "" || alerts.some((alert) => alert.id === id)) continue;
            const taskId = typeof item.taskId === "string" && item.taskId !== "" ? item.taskId : null;
            const taskName = typeof item.taskName === "string" && item.taskName !== "" ? item.taskName : null;
            const fallbackText =
              kind === "budget_paused"
                ? budgetAlertText()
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
        if (alerts.some((alert) => alert.kind === "budget_paused" && !alert.resolved)) budgetPaused = true;
        const saved = raw.resumeWait;
        if (
          isRecord(saved) &&
          [saved.attempt, saved.max, saved.delayMs, saved.erroredAt, saved.dueAt].every((value) => Number.isFinite(value))
        ) {
          restoredResume = { attempt: saved.attempt, max: saved.max, delayMs: saved.delayMs, erroredAt: saved.erroredAt, dueAt: saved.dueAt };
        }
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
            // A queued resume gets the same freshness check as a waiting one, so it goes back to the caller.
            const { attempt, max, delayMs, erroredAt } = event;
            restoredResume ??= { attempt, max, delayMs, erroredAt, dueAt: erroredAt + delayMs };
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
    shutdown(): void {
      shuttingDown = true;
      clearInputHold();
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
    getQueueLength(): number {
      return queue.length;
    },
    getPaused(): PausedReason {
      return paused;
    },
  };
  return arbiter;
}
