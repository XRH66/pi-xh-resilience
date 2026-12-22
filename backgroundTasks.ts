// starter-slice1/extensions/xh-resilience/backgroundTasks.ts
// Tracks bg_run tasks and wakes the model once when they end. A bg_run call is taken over by setting
// event.input.triggerOnCompletion = false in place; the call is matched to its task id through toolCallId, and the
// end is queued in the arbiter, which merges tasks that finish together into one message.

import type { ExtensionContext } from "@earendil-works/pi-coding-agent";
import type { Arbiter } from "./arbiter.ts";
import { firstString, normalizeTerminalStatus } from "./arbiterEvents.ts";
import {
  extractBgRunInfo,
  extractTerminalTaskInfo,
  isRunning,
  isWatchable,
  readNotificationTaskInfo,
  rewriteBgRunCompletionGuidance,
  type BgRunInfo,
  type TerminalTaskInfo,
} from "./bgTaskInfo.ts";
import type { BranchScan, RunningBgTask } from "./branchScan.ts";
import { isPlainRecord as isRecord } from "./extensionSettings.ts";
import type { HostRuntime } from "./hostRuntime.ts";
import type { WakeQueue } from "./wakeQueue.ts";
import type { Watchdog } from "./watchdog.ts";

const EARLY_TERMINAL_LIMIT = 30;

export function resolveCoalesceEnabled(env: Record<string, string | undefined> = process.env): boolean {
  const raw = env?.XH_BG_COALESCE;
  return !(typeof raw === "string" && raw.trim().toLowerCase() === "off");
}

interface PendingTakeover {
  fallback: boolean;
}

export interface BackgroundTasks {
  /** tool_call: take over the completion wake of a bg_run call. */
  onToolCall(event: any): void;
  /** tool_result: returns replacement content when the model should be told that it will be woken. */
  onToolResult(result: any, ctx: ExtensionContext | undefined): any[] | undefined;
  onTerminalEvent(payload: unknown): void;
  onNotification(taskId: string, message: any): void;
  clear(): void;
  /** Restore, step 1: what the history says is running. */
  adopt(scan: BranchScan): void;
  /** Restore, step 2, once the arbiter has read its state file: settle what ended meanwhile, watch the rest. */
  reconcile(scan: BranchScan, ctx: ExtensionContext | undefined): void;
}

export function createBackgroundTasks(
  runtime: HostRuntime,
  arbiter: Arbiter,
  wake: WakeQueue,
  watchdog: Watchdog,
  activeIds: Set<string>,
  options: { enabled: boolean },
): BackgroundTasks {
  const pendingTakeovers = new Map<string, PendingTakeover>();
  const runningTasks = new Map<string, RunningBgTask>();
  const earlyTerminals = new Map<string, TerminalTaskInfo>();

  function rememberEarlyTerminal(info: TerminalTaskInfo): void {
    earlyTerminals.set(info.taskId, info);
    if (earlyTerminals.size > EARLY_TERMINAL_LIMIT) {
      const oldest = earlyTerminals.keys().next().value;
      if (oldest !== undefined) earlyTerminals.delete(oldest);
    }
  }

  function maybePumpIfNoRunning(): void {
    if (runningTasks.size === 0 && arbiter.getQueueLength() > 0) wake.pump();
  }

  function processTerminalTask(info: TerminalTaskInfo): void {
    const record = runningTasks.get(info.taskId);
    if (!record) {
      if (!arbiter.hasWoken(info.taskId)) {
        // A taken-over task whose earlier terminal event is still queued: keep only the latest status.
        if (arbiter.hasQueuedTerminal(info.taskId)) {
          arbiter.enqueueTerminal({
            taskId: info.taskId,
            name: info.name || info.taskId,
            status: info.status,
            endedAt: runtime.nowMs(),
          });
          if (!runtime.isBusy()) wake.pump();
        } else {
          rememberEarlyTerminal(info);
        }
      }
      return;
    }
    runningTasks.delete(info.taskId);
    earlyTerminals.delete(info.taskId);
    if (!record.takeover || arbiter.hasWoken(info.taskId)) {
      maybePumpIfNoRunning();
      return;
    }
    const at = runtime.nowMs();
    arbiter.enqueueTerminal({
      taskId: info.taskId,
      name: info.name || record.name || info.taskId,
      status: info.status,
      endedAt: at,
    });
    wake.noteTaskEnded(at);
    if (runtime.isBusy()) {
      // Model is running: stay in the arbiter queue until agent_settled. While other tasks still run the
      // legacy merge-window timer is kept (it only flushes without sending); once nothing else is running
      // the window is dropped and the queued batch waits for settle.
      if (record.degraded || runningTasks.size === 0) {
        wake.cancelMerge();
      } else {
        wake.pumpMerged();
      }
      return;
    }
    if (runtime.isClosing()) return;
    if (record.degraded || runningTasks.size === 0) {
      wake.pump();
      return;
    }
    wake.pumpMerged();
  }

  function emergencyWakeFallback(): void {
    // Last resort: wake for every tracked taken-over running task that has not been woken yet.
    try {
      const at = runtime.nowMs();
      for (const record of [...runningTasks.values()]) {
        if (!record.takeover || arbiter.hasWoken(record.taskId)) continue;
        watchdog.stop(record.taskId);
        runningTasks.delete(record.taskId);
        earlyTerminals.delete(record.taskId);
        activeIds.delete(record.taskId);
        arbiter.enqueueTerminal({ taskId: record.taskId, name: record.name || record.taskId, status: "failed", endedAt: at });
      }
      arbiter.onActivityChanged();
      wake.pump();
    } catch {
      // Emergency fallback must never throw into Pi's event bus.
    }
  }

  function handleTerminalEvent(payload: unknown): void {
    let id = "";
    try {
      const p = payload as any;
      const task = isRecord(p?.task) ? p.task : isRecord(p?.task?.task) ? p.task.task : p;
      id = firstString(task?.id, task?.taskId, p?.taskId, p?.id);
    } catch {
      id = "";
    }
    if (id !== "") {
      watchdog.stop(id);
      activeIds.delete(id);
    }
    if (!options.enabled) {
      if (id !== "") {
        runningTasks.delete(id);
        earlyTerminals.delete(id);
      }
      arbiter.onActivityChanged();
      return;
    }
    const recordBefore = id !== "" ? runningTasks.get(id) : undefined;
    let parsed: TerminalTaskInfo | null = null;
    try {
      parsed = extractTerminalTaskInfo(payload, id, recordBefore?.name);
      if (!parsed) {
        // Malformed/unreadable terminal payload: prefer an extra immediate wake over losing the notification.
        emergencyWakeFallback();
        return;
      }
      processTerminalTask(parsed);
      arbiter.onActivityChanged();
    } catch {
      // Fallback: immediate wake for this task (if it was taken over) plus anything already batched.
      emergencyWakeFallback();
    }
  }

  // Returns true only when this bg_run result belongs to a cleanly taken-over call (pending record present,
  // not degraded) and a task id was read from the result; the guidance rewrite uses this exact condition.
  function trackBgRunResult(result: any): boolean {
    if (!options.enabled) return false;
    const toolCallId = firstString(result?.toolCallId);
    const pending = toolCallId !== "" ? pendingTakeovers.get(toolCallId) : undefined;
    if (toolCallId !== "") pendingTakeovers.delete(toolCallId);
    let info: BgRunInfo | null = null;
    try {
      info = extractBgRunInfo(result?.details);
    } catch {
      info = null;
    }
    if (!info) return false;
    const existing = runningTasks.get(info.taskId);
    const takeover = pending !== undefined || existing?.takeover === true;
    const degraded = pending?.fallback === true || existing?.degraded === true;
    const cleanTakeover = pending !== undefined && pending.fallback === false && !degraded;
    const record: RunningBgTask = {
      taskId: info.taskId,
      name: info.name || existing?.name || info.taskId,
      takeover,
      degraded,
    };
    if (info.status !== undefined && info.status !== "running") {
      // bg_run results normally report running; if one already carries a terminal status, treat it as ended.
      runningTasks.set(info.taskId, record);
      activeIds.delete(info.taskId);
      processTerminalTask({ taskId: info.taskId, name: record.name, status: normalizeTerminalStatus(info.status) });
      return cleanTakeover;
    }
    runningTasks.set(info.taskId, record);
    const early = earlyTerminals.get(info.taskId);
    if (early) {
      earlyTerminals.delete(info.taskId);
      processTerminalTask(early);
    }
    return cleanTakeover;
  }

  function handleNotification(id: string, message?: any): void {
    if (id === "") return;
    watchdog.stop(id);
    activeIds.delete(id);
    if (!options.enabled) {
      runningTasks.delete(id);
      earlyTerminals.delete(id);
      arbiter.onActivityChanged();
      return;
    }
    earlyTerminals.delete(id);
    const record = runningTasks.get(id);
    if (record && record.takeover && !arbiter.hasWoken(id)) {
      // Normally the terminal event arrived before the notification. If the notification is the first end
      // signal we observed (for example after a reload), use its status/name rather than dropping the wake.
      const { name, status } = readNotificationTaskInfo(message, id, record.name);
      runningTasks.delete(id);
      processTerminalTask({ taskId: id, name, status });
      arbiter.onActivityChanged();
      return;
    }
    runningTasks.delete(id);
    maybePumpIfNoRunning();
    arbiter.onActivityChanged();
  }

  function onToolCall(event: any): void {
    if (!options.enabled || event?.toolName !== "bg_run") return;
    const input = event.input;
    if (!isRecord(input)) return;
    if (input.triggerOnCompletion === false) return; // model explicitly opted out: do not take over
    // Without a toolCallId the later tool_result cannot be paired with this takeover, so the task would never be
    // woken. Leave Pi's native completion trigger in place instead.
    const toolCallId = firstString(event.toolCallId);
    if (toolCallId === "") return;
    let fallback = false;
    try {
      input.triggerOnCompletion = false;
      fallback = input.triggerOnCompletion !== false;
    } catch {
      fallback = true;
    }
    // On fallback the native trigger stays enabled; still wake at once on completion (an extra wake is acceptable).
    pendingTakeovers.set(toolCallId, { fallback });
  }

  function onToolResult(result: any, ctx: ExtensionContext | undefined): any[] | undefined {
    if (result?.isError) {
      pendingTakeovers.delete(firstString(result.toolCallId));
      return undefined;
    }
    let cleanTakeover = false;
    try {
      cleanTakeover = trackBgRunResult(result);
    } catch {
      // The task is recorded before anything here can fail, so its end still wakes the model.
    }
    const info = extractBgRunInfo(result?.details);
    if (info) {
      const before = activeIds.has(info.taskId);
      if (isRunning(info)) activeIds.add(info.taskId);
      else activeIds.delete(info.taskId);
      if (before || isRunning(info)) arbiter.onActivityChanged();
      if (isWatchable(info)) watchdog.add(info, ctx);
    }
    // The executed bg_run saw triggerOnCompletion:false, so its receipt says notification-only. For a clean takeover
    // show the model the notification-and-wake wording instead, so it does not switch to foreground polling.
    return cleanTakeover ? rewriteBgRunCompletionGuidance(result.content) : undefined;
  }

  function clear(): void {
    pendingTakeovers.clear();
    runningTasks.clear();
    earlyTerminals.clear();
    activeIds.clear();
  }

  function reconcile(scan: BranchScan, ctx: ExtensionContext | undefined): void {
    const settle = (id: string): void => {
      scan.watchable.delete(id);
      scan.running.delete(id);
      activeIds.delete(id);
    };
    // Queued after the state-file items, so an end notification in the branch (the latest state) replaces a
    // persisted stall or older status of the same task.
    for (const info of scan.unreadEnded) {
      if (!arbiter.hasWoken(info.taskId)) arbiter.enqueueTerminal(info);
    }
    // A task whose end is already queued (from the state file) is not running any more, even though its end
    // notification never reached the branch (service restart between end and delivery). Point the wake at its
    // output file instead of the missing notification.
    for (const id of new Set([...scan.running.keys(), ...scan.watchable.keys(), ...activeIds])) {
      if (!arbiter.hasQueuedTerminal(id)) continue;
      const outputPath = scan.watchable.get(id)?.outputPath ?? "";
      if (outputPath !== "") arbiter.attachTerminalOutput(id, outputPath);
      settle(id);
    }
    // A restored task whose process is gone (killed together with the services, or ended while nobody was
    // listening) will never send an end notification. Count it as ended and point the wake at its output file.
    // Tasks without a pid, or whose check fails, stay running as before.
    for (const task of [...scan.watchable.values()]) {
      const id = task.taskId;
      if (typeof task.pid !== "number" || arbiter.hasWoken(id) || arbiter.hasQueuedTerminal(id)) continue;
      let alive = true;
      try {
        alive = runtime.isProcessAlive(task.pid);
      } catch {
        alive = true;
      }
      if (alive) continue;
      arbiter.enqueueTerminal({ taskId: id, name: scan.running.get(id)?.name || task.name || id, status: "killed", endedAt: runtime.nowMs() });
      arbiter.attachTerminalOutput(id, task.outputPath);
      settle(id);
      scan.endedTaskIds.add(id);
    }
    for (const id of scan.endedTaskIds) arbiter.resolveTaskStuck(id);
    for (const [id, record] of scan.running) {
      if (!arbiter.hasWoken(id)) runningTasks.set(id, record);
    }
    for (const task of scan.watchable.values()) watchdog.add(task, ctx, scan.reportedIds.has(task.taskId));
  }

  return {
    onToolCall,
    onToolResult,
    onTerminalEvent: handleTerminalEvent,
    onNotification: handleNotification,
    clear,
    adopt(scan) {
      for (const id of scan.activeIds) activeIds.add(id);
    },
    reconcile,
  };
}
