// starter-slice1/extensions/xh-resilience/watchdog.ts
// Stall watchdog for ordinary bg_run tasks: every 30 s, compare each task's output file with the last look. A task
// silent for longer than its threshold is reported once per silence segment; new output starts a new segment.
// The threshold is the declared quiet time, or the larger of the base minutes and the task's own output rhythm.
// Before reporting, a task whose process tree still uses CPU or does I/O is given another silence period.

import * as fs from "node:fs";
import * as path from "node:path";
import type { ExtensionContext } from "@earendil-works/pi-coding-agent";
import { unrefTimer, type Arbiter } from "./arbiter.ts";
import type { FileStat, StallEvent } from "./arbiterEvents.ts";
import type { BgRunInfo } from "./bgTaskInfo.ts";
import { normalizeSample, PROCESS_QUERY_TIMEOUT_MS, type ProcessSample } from "./processTree.ts";
import type { HostRuntime, TimerHandle } from "./hostRuntime.ts";
import type { WakeQueue } from "./wakeQueue.ts";

export const WATCHDOG_INTERVAL_MS = 30_000;
const PROCESS_CHECK_INTERVAL_MS = 30_000;
const PROCESS_CPU_ACTIVE_DELTA_SECONDS = 0.5;
const MAX_SILENT_THRESHOLD_MS = 24 * 60 * 60 * 1000;

interface StallReport {
  minutes: number;
  silentMs: number;
  thresholdMs: number;
}

function sameStat(a: FileStat | null, b: FileStat | null): boolean {
  if (a === null && b === null) return true;
  if (a === null || b === null) return false;
  return a.size === b.size && a.mtimeMs === b.mtimeMs;
}

export function defaultStatFile(filePath: string): FileStat | null {
  try {
    const stat = fs.statSync(filePath);
    return { size: stat.size, mtimeMs: stat.mtimeMs };
  } catch {
    return null;
  }
}

interface WatchState {
  taskId: string;
  name: string;
  outputPath: string;
  pid?: number;
  lastStat: FileStat | null;
  lastChangeAt: number;
  reported: boolean;
  /** Silence judgment layers. */
  declaredMinutes?: number;
  maxOutputGapMs: number;
  lastOutputAt: number | null;
  stuckSegments: number;
  probeSeq: number;
  probing: boolean;
  probeTimer: TimerHandle;
  probeFirst: ProcessSample | null;
}

export interface Watchdog {
  add(task: BgRunInfo, ctx: ExtensionContext | undefined, reported?: boolean): void;
  stop(taskId: string): void;
  /** Forget every task and stop the check timer. */
  clear(): void;
  /** Start or stop the check timer after the settings changed. */
  applySettings(): void;
  /** Is a queued stall report still true? Asked right before it is sent. */
  isStallFresh(event: StallEvent): boolean;
  /** Returns the task name, or null when the task is not being watched. */
  declareQuiet(taskId: string, minutes: number): string | null;
  count(): number;
}

export function createWatchdog(runtime: HostRuntime, arbiter: Arbiter, wake: WakeQueue): Watchdog {
  const watches = new Map<string, WatchState>();
  let watchdogTimer: TimerHandle = null;

  function stopWatchdogTimer(): void {
    if (watchdogTimer !== null) {
      runtime.clearInterval(watchdogTimer);
      watchdogTimer = null;
    }
  }

  function ensureWatchdogTimer(): void {
    if (watchdogTimer !== null || watches.size === 0 || runtime.isClosing()) return;
    if (runtime.settings().stallBaseMinutes <= 0) return;
    watchdogTimer = runtime.setInterval(runWatchdogCheck, WATCHDOG_INTERVAL_MS);
    unrefTimer(watchdogTimer);
  }

  function cancelProbe(watch: WatchState): void {
    watch.probeSeq += 1;
    watch.probing = false;
    watch.probeFirst = null;
    if (watch.probeTimer !== null) {
      try {
        runtime.clearTimeout(watch.probeTimer);
      } catch {
        // Ignore.
      }
      watch.probeTimer = null;
    }
  }

  function stopWatch(taskId: string): void {
    if (taskId === "") return;
    const watch = watches.get(taskId);
    if (watch) {
      cancelProbe(watch);
      watches.delete(taskId);
    }
    try {
      arbiter.resolveTaskStuck(taskId);
    } catch {
      // Never block task cleanup on alert bookkeeping.
    }
    if (watches.size === 0) stopWatchdogTimer();
  }

  function addWatch(task: BgRunInfo, ctx: ExtensionContext | undefined, reported = false): void {
    if (watches.has(task.taskId)) return;
    const baseCwd = ctx?.cwd || process.cwd();
    const outputPath = path.resolve(baseCwd, task.outputPath);
    watches.set(task.taskId, {
      taskId: task.taskId,
      name: task.name || task.taskId,
      outputPath,
      pid: task.pid,
      lastStat: runtime.statFile(outputPath),
      lastChangeAt: runtime.nowMs(),
      reported,
      declaredMinutes: undefined,
      maxOutputGapMs: 0,
      lastOutputAt: null,
      stuckSegments: reported ? 1 : 0,
      probeSeq: 0,
      probing: false,
      probeTimer: null,
      probeFirst: null,
    });
    ensureWatchdogTimer();
  }

  function stallThresholdFor(watch: WatchState): number {
    if (runtime.settings().stallBaseMinutes <= 0) return 0;
    if (watch.declaredMinutes !== undefined) {
      return Math.min(MAX_SILENT_THRESHOLD_MS, watch.declaredMinutes * 60_000);
    }
    const baseMs = runtime.settings().stallBaseMinutes * 60_000;
    const learnedMs = watch.maxOutputGapMs * runtime.settings().stallGapFactor;
    return Math.min(MAX_SILENT_THRESHOLD_MS, Math.max(baseMs, learnedMs));
  }

  function runProcessQuery(pid: number, timeoutMs: number): Promise<ProcessSample | null> {
    return new Promise((resolve) => {
      let settled = false;
      let timeoutHandle: TimerHandle = null;
      const finish = (value: ProcessSample | null): void => {
        if (settled) return;
        settled = true;
        if (timeoutHandle !== null) {
          try {
            runtime.clearTimeout(timeoutHandle);
          } catch {
            // Ignore.
          }
          timeoutHandle = null;
        }
        resolve(value);
      };
      let raw: any;
      try {
        raw = runtime.queryProcessTree(pid);
      } catch {
        finish(null);
        return;
      }
      if (raw && typeof raw.then === "function") {
        try {
          timeoutHandle = runtime.setTimeout(() => {
            timeoutHandle = null;
            finish(null);
          }, timeoutMs);
          unrefTimer(timeoutHandle);
        } catch {
          timeoutHandle = null;
        }
        Promise.resolve(raw).then(
          (value: unknown) => finish(normalizeSample(value)),
          () => finish(null),
        );
      } else {
        finish(normalizeSample(raw));
      }
    });
  }

  function finishStallReport(watch: WatchState, pending: StallReport): void {
    if (runtime.isClosing()) return;
    if (watches.get(watch.taskId) !== watch) return;
    watch.stuckSegments += 1;
    if (runtime.settings().stallEscalate && watch.stuckSegments >= 2) {
      // Second (and later) silence segment: do not wake the model; alert the user instead.
      arbiter.addTaskStuckAlert(watch.taskId, watch.name);
      return;
    }
    arbiter.enqueueStall({
      taskId: watch.taskId,
      name: watch.name,
      minutes: pending.minutes,
      silentMs: pending.silentMs,
      thresholdMs: pending.thresholdMs,
      outputPath: watch.outputPath,
      detectedAt: runtime.nowMs(),
      observedStat: watch.lastStat,
    });
    wake.pump();
  }

  function stillCurrent(watch: WatchState, seq: number): boolean {
    return !runtime.isClosing() && watches.get(watch.taskId) === watch && watch.probeSeq === seq;
  }

  async function secondProbePhase(
    watch: WatchState,
    seq: number,
    pending: StallReport,
  ): Promise<void> {
    if (!stillCurrent(watch, seq)) return;
    const pid = watch.pid as number;
    const second = await runProcessQuery(pid, PROCESS_QUERY_TIMEOUT_MS);
    if (!stillCurrent(watch, seq)) return;
    watch.probing = false;
    watch.probeTimer = null;
    const first = watch.probeFirst;
    watch.probeFirst = null;
    if (!second || !first) {
      // Query failed / timed out: skip this layer and report as usual.
      finishStallReport(watch, pending);
      return;
    }
    const cpuDelta = second.cpuSeconds - first.cpuSeconds;
    const ioIncreased = second.readBytes > first.readBytes || second.writeBytes > first.writeBytes;
    if (cpuDelta > PROCESS_CPU_ACTIVE_DELTA_SECONDS || ioIncreased) {
      // Still doing work: do not report; restart the silence timer from now.
      watch.lastChangeAt = runtime.nowMs();
      watch.reported = false;
      return;
    }
    finishStallReport(watch, pending);
  }

  function startProcessProbe(
    watch: WatchState,
    pending: StallReport,
  ): void {
    if (watch.probing) return;
    watch.probing = true;
    const seq = ++watch.probeSeq;
    const pid = watch.pid as number;
    void (async () => {
      const first = await runProcessQuery(pid, PROCESS_QUERY_TIMEOUT_MS);
      if (!stillCurrent(watch, seq)) return;
      if (!first) {
        watch.probing = false;
        watch.probeFirst = null;
        finishStallReport(watch, pending);
        return;
      }
      watch.probeFirst = first;
      try {
        watch.probeTimer = runtime.setTimeout(() => {
          watch.probeTimer = null;
          void secondProbePhase(watch, seq, pending);
        }, PROCESS_CHECK_INTERVAL_MS);
        unrefTimer(watch.probeTimer);
      } catch {
        watch.probeTimer = null;
        watch.probeFirst = null;
        watch.probing = false;
        finishStallReport(watch, pending);
      }
    })();
  }

  function runWatchdogCheck(): void {
    if (runtime.isClosing()) return;
    if (runtime.settings().stallBaseMinutes <= 0) return;
    const current = runtime.nowMs();
    for (const watch of [...watches.values()]) {
      const stat = runtime.statFile(watch.outputPath);
      if (!sameStat(stat, watch.lastStat)) {
        // New output observed: learn this task's rhythm, reset the silence timer and any probe.
        if (watch.lastOutputAt !== null) {
          const gap = Math.max(0, current - watch.lastOutputAt);
          if (gap > watch.maxOutputGapMs) watch.maxOutputGapMs = gap;
        }
        watch.lastOutputAt = current;
        watch.lastStat = stat;
        watch.lastChangeAt = current;
        watch.reported = false;
        cancelProbe(watch);
        continue;
      }
      if (watch.reported || watch.probing) continue;
      const silentMs = current - watch.lastChangeAt;
      const thresholdMs = stallThresholdFor(watch);
      if (thresholdMs <= 0 || silentMs < thresholdMs) continue;
      watch.reported = true;
      const minutes = Math.max(1, Math.floor(silentMs / 60_000));
      const pending = { minutes, silentMs, thresholdMs };
      if (runtime.settings().stallProcessCheck && typeof watch.pid === "number" && Number.isFinite(watch.pid) && watch.pid > 0) {
        startProcessProbe(watch, pending);
        continue;
      }
      finishStallReport(watch, pending);
    }
  }

  return {
    add: addWatch,
    stop: stopWatch,
    clear() {
      for (const watch of watches.values()) cancelProbe(watch);
      watches.clear();
      stopWatchdogTimer();
    },
    applySettings() {
      if (runtime.settings().stallBaseMinutes <= 0) stopWatchdogTimer();
      else ensureWatchdogTimer();
    },
    isStallFresh(event) {
      const watch = watches.get(event.taskId);
      // A stall restored from the state file has no output snapshot: trust it unless the task is being watched and
      // its output already changed since the restore.
      if (event.restoredFromState) return !watch || sameStat(runtime.statFile(watch.outputPath), watch.lastStat);
      if (!watch) return false;
      if (!sameStat(runtime.statFile(watch.outputPath), event.observedStat ?? null)) return false;
      return watch.lastChangeAt <= event.detectedAt;
    },
    declareQuiet(taskId, minutes) {
      const watch = watches.get(taskId);
      if (!watch) return null;
      watch.declaredMinutes = minutes;
      return watch.name;
    },
    count: () => watches.size,
  };
}

/** xh_bg_expect_quiet: the model declares how long a silent-by-design task may stay quiet. */
export function createExpectQuietTool(watchdog: Watchdog) {
  const failure = (text: string) => ({ content: [{ type: "text", text }], details: { ok: false } });
  return {
    name: "xh_bg_expect_quiet",
    label: "Declare expected background-task quiet period",
    description:
      "为一个预计长时间没有输出的后台任务声明正常静默时长（分钟，1–1440）。仅当长时间无输出属正常时才调用，不是用来关掉看门狗的；任务不存在或已结束时返回错误文字。",
    promptSnippet: "Declare expected quiet minutes for a background task that is silent by design (not to disable the watchdog)",
    parameters: {
      type: "object",
      properties: {
        taskId: { type: "string", description: "bg_run 返回的后台任务 id" },
        minutes: { type: "number", minimum: 1, maximum: 1440, description: "预计正常无输出的最长分钟数（1–1440）" },
      },
      required: ["taskId", "minutes"],
      additionalProperties: false,
    },
    async execute(_toolCallId: string, params: any, _signal: any, _onUpdate: any) {
      const taskId = typeof params?.taskId === "string" ? params.taskId.trim() : "";
      if (taskId === "") {
        return failure("错误：taskId 必须是非空的任务 id 字符串。");
      }
      const minutes = params?.minutes;
      if (typeof minutes !== "number" || !Number.isFinite(minutes) || minutes < 1 || minutes > 1440) {
        return failure("错误：minutes 必须是 1–1440 之间的数字。");
      }
      const name = watchdog.declareQuiet(taskId, minutes);
      if (name === null) return failure("错误：任务 " + taskId + " 不存在或已结束，无法声明静默时长。");
      return {
        content: [{ type: "text", text: "已声明：任务 " + name + "（" + taskId + "）预计最长 " + minutes + " 分钟无输出仍属正常。" }],
        details: { ok: true, taskId, minutes },
      };
    },
  };
}
