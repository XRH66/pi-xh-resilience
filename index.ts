// starter-slice1/extensions/xh-resilience/index.ts
// Resilience extension for Pi 1.10+ (Win11 x64). This file only wires Pi's events to the parts:
//   autoResume.ts       resume after a model error (which kind: modelErrors.ts; rules: resumeRules.ts)
//   modelSwitch.ts      go on with the backup model when waiting does not help
//   backgroundTasks.ts  one merged wake for bg_run tasks that ended (payload reading in bgTaskInfo.ts)
//   watchdog.ts         report tasks that stay silent for too long (process check in processTree.ts)
//   wakeQueue.ts        when the queued events are handed to the model
//   arbiter.ts          the one queue for all automatic messages, its limits (progress.ts), alerts and state file
//   branchScan.ts       what the session history says after a start or reload
// Environment: XH_BG_COALESCE=off disables the takeover; see xhConfig.ts for the settings.

import * as os from "node:os";
import * as path from "node:path";
import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import { createArbiter } from "./arbiter.ts";
import { extractNotificationTaskId, NOTIFICATION_CUSTOM_TYPE, type FileStat } from "./arbiterEvents.ts";
import { cleanupOldArbiterFiles, isValidSessionId } from "./arbiterStateFile.ts";
import { createAutoResume } from "./autoResume.ts";
import { createBackgroundTasks, resolveCoalesceEnabled } from "./backgroundTasks.ts";
import { scanBranch, TOGGLE_ENTRY_TYPE } from "./branchScan.ts";
import { createSettingsStore, errorMessage, modelOptionsFromRegistry } from "./extensionSettings.ts";
import type { HostRuntime, TimerHandle } from "./hostRuntime.ts";
import { leaveFailedModel } from "./modelSwitch.ts";
import { defaultIsProcessAlive, defaultQueryProcessTree, type ProcessQuery } from "./processTree.ts";
import { INJECTED_INPUT_ENTRY_TYPE, isSuccessfulAssistant } from "./resumeRules.ts";
import { createWakeQueue } from "./wakeQueue.ts";
import { createExpectQuietTool, createWatchdog, defaultStatFile } from "./watchdog.ts";
import { NO_BACKUP_OPTION, resilienceSettings, type ResilienceValues } from "./xhConfig.ts";

const TERMINAL_CHANNEL = "pi-background-tasks:terminal:v1";

export interface ResilienceDeps {
  now?: () => number;
  setTimeout?: (fn: () => void, ms: number) => TimerHandle;
  clearTimeout?: (handle: TimerHandle) => void;
  setInterval?: (fn: () => void, ms: number) => TimerHandle;
  clearInterval?: (handle: TimerHandle) => void;
  statFile?: (filePath: string) => FileStat | null;
  env?: Record<string, string | undefined>;
  /** Root for xh-arbiter/ and xh-config/. Defaults to ~/.pi/agent; tests must inject a temp directory. */
  piAgentRoot?: string;
  /** Injectable process-tree sampler for the watchdog process check (tests never launch PowerShell). */
  queryProcessTree?: ProcessQuery;
  /** Injectable liveness check used on session restore (tests never probe real processes). */
  isProcessAlive?: (pid: number) => boolean;
  /** Log sink for config validation / state write failures (defaults to console.warn). */
  log?: (message: string) => void;
}

function sessionIdOf(ctx: ExtensionContext | undefined): string | null {
  for (const read of [() => (ctx as any)?.sessionManager?.getSessionId?.(), () => (ctx as any)?.sessionId]) {
    try {
      const id = read();
      if (isValidSessionId(id)) return id;
    } catch {
      // Ignore malformed session manager.
    }
  }
  return null;
}

/** Exported for tests, which inject the clock, timers, files and processes. */
export function createXhResilience(pi: ExtensionAPI, deps: ResilienceDeps = {}): void {
  const env = deps.env ?? process.env;
  const piAgentRoot = deps.piAgentRoot ?? path.join(os.homedir(), ".pi", "agent");
  const isProcessAlive = deps.isProcessAlive ?? defaultIsProcessAlive;
  const log = (message: string): void => {
    try {
      if (deps.log) deps.log(message);
      else console.warn(message);
    } catch {
      // Logging must never throw into Pi's event bus.
    }
  };
  const nowMs = (): number => {
    try {
      const value = deps.now ? deps.now() : Date.now();
      if (Number.isFinite(value)) return value;
    } catch {
      // Fall through to the wall clock, so a clock failure cannot suppress a wake.
    }
    return Date.now();
  };

  let shuttingDown = false;
  let hostRunActive = false;
  let activeCtx: ExtensionContext | undefined;
  let modelRegistry: unknown;

  const settings = createSettingsStore<ResilienceValues>(() => resilienceSettings(modelOptionsFromRegistry(modelRegistry, NO_BACKUP_OPTION)), {
    // Hosts without registerTool (old or minimal test hosts) keep everything in memory, so ~/.pi is never touched.
    piAgentRoot: deps.piAgentRoot !== undefined || typeof (pi as any)?.registerTool === "function" ? piAgentRoot : null,
    env,
    now: nowMs,
    log,
  });

  const runtime: HostRuntime = {
    nowMs,
    setTimeout: deps.setTimeout ?? ((fn, ms) => globalThis.setTimeout(fn, ms)),
    clearTimeout: deps.clearTimeout ?? ((handle) => globalThis.clearTimeout(handle)),
    setInterval: deps.setInterval ?? ((fn, ms) => globalThis.setInterval(fn, ms)),
    clearInterval: deps.clearInterval ?? ((handle) => globalThis.clearInterval(handle)),
    statFile: deps.statFile ?? defaultStatFile,
    queryProcessTree: deps.queryProcessTree ?? defaultQueryProcessTree,
    isProcessAlive,
    settings: () => settings.values,
    isClosing: () => shuttingDown,
    isBusy() {
      if (hostRunActive) return true;
      try {
        return (activeCtx as any)?.isIdle?.() === false;
      } catch {
        return false;
      }
    },
    context: () => activeCtx,
    branch: () => branchOf(activeCtx),
  };

  const activeBgTasks = new Set<string>();
  const arbiter = createArbiter({
    now: nowMs,
    setTimeout: runtime.setTimeout,
    clearTimeout: runtime.clearTimeout,
    sendMessage: (message: any, options: any) => pi.sendMessage(message, options),
    piAgentRoot,
    log,
    isBusy: runtime.isBusy,
    getRunningBgTasks: () => activeBgTasks.size,
    isStallFresh: (event) => watchdog.isStallFresh(event),
  });
  const wake = createWakeQueue(runtime, arbiter);
  const watchdog = createWatchdog(runtime, arbiter, wake);
  const resume = createAutoResume(runtime, arbiter, {
    async switchModel(failed) {
      try {
        return await leaveFailedModel(pi, activeCtx, failed, settings.values.backupModel);
      } catch (err) {
        log("[xh-resilience] 换用备用模型失败：" + errorMessage(err));
        return "";
      }
    },
    notify: (message) => notify(activeCtx, message),
  });
  const coalesceEnabled = resolveCoalesceEnabled(env);
  const tasks = createBackgroundTasks(runtime, arbiter, wake, watchdog, activeBgTasks, { enabled: coalesceEnabled });
  arbiter.setLimits({ maxAutoTurns: settings.values.maxAutoTurns });

  function branchOf(ctx: ExtensionContext | undefined): any[] {
    const branch = (ctx as any)?.sessionManager?.getBranch?.();
    return Array.isArray(branch) ? branch : [];
  }

  function updateStatus(ctx: ExtensionContext | undefined): void {
    try {
      (ctx as any)?.ui?.setStatus?.("xh_resume", "自动续跑: " + (resume.isEnabled() ? "开启" : "关闭"));
    } catch {
      // UI is optional (headless / tests).
    }
  }

  function notify(ctx: ExtensionContext | undefined, message: string, level: "info" | "warning" = "info"): void {
    try {
      (ctx as any)?.ui?.notify?.(message, level);
    } catch {
      // UI is optional.
    }
  }

  function reloadSettings(force = false): void {
    try {
      if (force) settings.load();
      else if (!settings.refresh()) return;
      arbiter.setLimits({ maxAutoTurns: settings.values.maxAutoTurns });
      watchdog.applySettings();
    } catch (err) {
      log("[xh-resilience] 重读配置失败，沿用上一轮生效值：" + errorMessage(err));
    }
  }

  function clearTracking(): void {
    hostRunActive = false;
    resume.cancelTimer();
    wake.cancelMerge();
    wake.cancelRestoreCheck();
    watchdog.clear();
    tasks.clear();
  }

  function restore(ctx: ExtensionContext | undefined): void {
    shuttingDown = false;
    activeCtx = ctx ?? activeCtx;
    modelRegistry = ctx?.modelRegistry ?? modelRegistry;
    clearTracking();
    reloadSettings(true);

    const branch = branchOf(ctx);
    const scan = scanBranch(branch, coalesceEnabled, nowMs());
    tasks.adopt(scan);
    resume.onRestored(branch, scan.resumeEnabled);
    // Auto-turn count, unresolved alerts and queued events from this session's state file; events already covered by
    // a wake message in the branch are dropped.
    arbiter.restoreFromState(ctx, branch, scan.wokenIds);
    // Only after this session has read its own file.
    const sessionId = sessionIdOf(ctx);
    if (sessionId !== null) {
      try {
        cleanupOldArbiterFiles(piAgentRoot, nowMs(), log, sessionId, isProcessAlive);
      } catch {
        // Cleanup failure must never block session restore.
      }
    }
    const wait = arbiter.takeRestoredResume();
    if (wait) resume.restoreWait(wait, branch);
    tasks.reconcile(scan, ctx);
    // Pre-send review (already read / already woken / stale stall / same task latest) and one persist.
    arbiter.finalizeRestore(branch);
    arbiter.onActivityChanged();
    updateStatus(ctx);
    wake.scheduleRestoreCheck();
  }

  // --- Lifecycle / user input -------------------------------------------------

  pi.on("session_start", async (_event, ctx) => restore(ctx));
  pi.on("session_tree", async (_event, ctx) => restore(ctx));

  pi.on("session_shutdown", async () => {
    shuttingDown = true;
    clearTracking();
    arbiter.shutdown();
    if (typeof unsubscribeTerminal === "function") unsubscribeTerminal();
  });

  // A user prompt while waiting cancels the pending auto-resume timer, resets the auto-turn counter,
  // resolves the budget alert, and (when events are queued) attaches them as a summary to this turn's context.
  pi.on("input", async (event, ctx) => {
    activeCtx = ctx ?? activeCtx;
    if ((event as any)?.source === "extension") pi.appendEntry(INJECTED_INPUT_ENTRY_TYPE, {});
    else resume.resetAttempts();
    wake.cancelRestoreCheck();
    arbiter.setContext(ctx);
    resume.cancelWait();
    arbiter.onUserMessage(ctx);
  });

  pi.on("before_agent_start", async (event, ctx) => {
    activeCtx = ctx ?? activeCtx;
    hostRunActive = true;
    reloadSettings();
    arbiter.beforeAgentStart((event as any)?.messageType, ctx, branchOf(ctx));
    if (arbiter.getQueueLength() === 0) wake.cancelRestoreCheck();
  });

  // Request-time only: append [XH_PENDING_EVENTS] to the messages sent to the model for this call.
  // The returned messages are not persisted to the session and never shown in the UI.
  pi.on("context", async (event, ctx) => {
    activeCtx = ctx ?? activeCtx;
    const messages = Array.isArray((event as any)?.messages) ? (event as any).messages : [];
    return arbiter.onContext(messages) as any;
  });

  // Any new agent run (user prompt, background-task wakeup, etc.) supersedes a pending resume.
  pi.on("agent_start", async (_event, ctx) => {
    activeCtx = ctx ?? activeCtx;
    hostRunActive = true;
    arbiter.setContext(ctx);
    resume.cancelWait();
  });

  pi.on("agent_settled", async (event, ctx) => {
    activeCtx = ctx ?? activeCtx;
    hostRunActive = false;
    wake.cancelRestoreCheck();
    reloadSettings();
    const branch = branchOf(ctx);
    await resume.onSettled(branch, (event as any)?.aborted === true);
    // After the resume / alert, so the state written here never reads as completed in between.
    arbiter.onSettled(event as any, ctx, branch);
    if (!shuttingDown) arbiter.pump(ctx, branch);
  });

  // message_end fires for agent-loop messages; custom messages sent while idle with triggerTurn:false only use
  // the public session emit path, so terminal events (not message_end) are the primary end signal for takeover.
  pi.on("message_end", async (event, ctx) => {
    activeCtx = ctx ?? activeCtx;
    const message = (event as any)?.message;
    if (message?.role === "assistant") {
      if (isSuccessfulAssistant(message)) resume.onSuccess();
    } else if (message?.role === "custom" && message.customType === NOTIFICATION_CUSTOM_TYPE) {
      tasks.onNotification(extractNotificationTaskId(message.details, message.content), message);
    }
  });

  // --- bg_run -----------------------------------------------------------------

  // Pi's tool_call contract allows in-place mutation of event.input and does not re-validate afterwards.
  // Fusion workflows are separate tools (pi-background-tasks src/fusion-extension.ts), so they are not affected.
  pi.on("tool_call", async (event, ctx) => {
    activeCtx = ctx ?? activeCtx;
    try {
      tasks.onToolCall(event);
    } catch {
      // A throwing handler would block tool execution in Pi.
    }
  });

  pi.on("tool_result", async (event, ctx) => {
    activeCtx = ctx ?? activeCtx;
    if ((event as any)?.toolName !== "bg_run") return;
    try {
      const content = tasks.onToolResult(event, ctx);
      if (content !== undefined) return { content };
    } catch {
      // Never throw from tool_result.
    }
    return;
  });

  // pi-background-tasks emits this on its shared event bus for every terminal transition.
  let unsubscribeTerminal: unknown;
  try {
    unsubscribeTerminal = (pi as any).events?.on?.(TERMINAL_CHANNEL, (payload: unknown) => {
      try {
        tasks.onTerminalEvent(payload);
      } catch {
        // Never let an exception escape the shared event bus.
      }
    });
  } catch {
    // Older hosts without pi.events still rely on the notification message_end path.
  }

  try {
    (pi as any).registerTool?.(createExpectQuietTool(watchdog));
  } catch {
    // Tool registration failure must not break the extension.
  }

  // --- /xh-resume command (zero token) ----------------------------------------

  function setResumeEnabled(ctx: ExtensionContext, value: boolean): void {
    resume.setEnabled(value);
    if (!value) resume.cancelWait();
    pi.appendEntry(TOGGLE_ENTRY_TYPE, { enabled: value, updatedAt: new Date().toISOString() });
    updateStatus(ctx);
    notify(ctx, "自动续跑: " + (value ? "已开启" : "已关闭"));
  }

  /** Drop only the pending wait; the toggle stays as it is for later failures. */
  function cancelPendingResume(ctx: ExtensionContext): void {
    const queued = arbiter.dropQueuedResume();
    const hadResume = resume.isWaiting() || queued;
    resume.cancelWait();
    // Background reminders that were waiting behind the resume are released now.
    const sent = wake.pump();
    const left = arbiter.getQueueLength();
    updateStatus(ctx);
    notify(
      ctx,
      "自动续跑: " +
        (hadResume ? "已取消本次等待（开关仍开启）" : "当前没有等待中的续跑") +
        (sent ? "；排队中的后台提醒已发给模型" : left > 0 ? "；还有 " + left + " 条后台提醒在排队，暂时不能发送" : ""),
    );
  }

  pi.registerCommand("xh-resume", {
    description: "自动续跑开关与状态：/xh-resume [on|off|cancel|status]（cancel 只取消这一次等待）",
    handler: async (args, ctx) => {
      const arg = (args ?? "").trim().toLowerCase();
      if (arg === "" || arg === "status") {
        updateStatus(ctx);
        notify(
          ctx,
          "自动续跑: " + (resume.isEnabled() ? "开启" : "关闭") + "（本次出错已续跑 " + resume.attempts() + "/" + settings.values.resumeAttempts + " 次；卡住检测正在监视 " + watchdog.count() + " 个任务）",
        );
      } else if (["on", "enable", "true", "1"].includes(arg)) setResumeEnabled(ctx, true);
      else if (["off", "disable", "false", "0"].includes(arg)) setResumeEnabled(ctx, false);
      else if (arg === "cancel" || arg === "skip") cancelPendingResume(ctx);
      else notify(ctx, "不支持的参数「" + arg + "」，可选：/xh-resume on | off | cancel | status", "warning");
    },
  });
}

export default function xhResilience(pi: ExtensionAPI): void {
  createXhResilience(pi);
}
