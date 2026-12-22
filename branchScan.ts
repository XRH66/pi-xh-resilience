// starter-slice1/extensions/xh-resilience/branchScan.ts
// Reads the session history once after a start, reload or branch switch, and reports which background tasks still
// run, which ended unread, and what was already sent. Pure: it changes nothing.

import { extractNotificationTaskId, firstString, NOTIFICATION_CUSTOM_TYPE, WAKE_CUSTOM_TYPE } from "./arbiterEvents.ts";
import { extractBgRunInfo, isRunning, isWatchable, readNotificationTaskInfo, type BgRunInfo, type TerminalTaskInfo } from "./bgTaskInfo.ts";
import { isPlainRecord as isRecord } from "./extensionSettings.ts";

export const TOGGLE_ENTRY_TYPE = "xh_resume_toggle";
const STALL_CUSTOM_TYPE = "xh_bg_stall"; // legacy customType, only read from old session branches

export interface RunningBgTask {
  taskId: string;
  name: string;
  /** true when this extension took responsibility for waking the model for this bg_run call. */
  takeover: boolean;
  /** true when takeover bookkeeping hit an error and must fall back to an immediate wake. */
  degraded: boolean;
}

export interface BranchScan {
  resumeEnabled: boolean;
  /** Started and without an end notification in the branch. */
  running: Map<string, RunningBgTask>;
  /** The part of them the stall watchdog covers. */
  watchable: Map<string, BgRunInfo>;
  activeIds: Set<string>;
  /** Already reported as stalled. */
  reportedIds: Set<string>;
  /** Already covered by a wake message: final truth, never sent again. */
  wokenIds: Set<string>;
  /** Ended after the last assistant message, so the model has not seen it. */
  unreadEnded: Array<TerminalTaskInfo & { endedAt: number }>;
  endedTaskIds: Set<string>;
}

function inferTakeover(info: BgRunInfo, toolCallId: unknown, argsByCallId: Map<string, any>): boolean {
  if (info.triggerOnCompletion === true) return false;
  const callId = firstString(toolCallId);
  const args = callId !== "" ? argsByCallId.get(callId) : undefined;
  if (isRecord(args) && args.triggerOnCompletion === false) return false;
  return true;
}

export function scanBranch(branch: any[], coalesceEnabled: boolean, nowMs: number): BranchScan {
  const scan: BranchScan = {
    resumeEnabled: true,
    running: new Map(),
    watchable: new Map(),
    activeIds: new Set(),
    reportedIds: new Set(),
    wokenIds: new Set(),
    unreadEnded: [],
    endedTaskIds: new Set(),
  };
  const argsByCallId = new Map<string, any>();
  let lastAssistantIndex = -1;
  for (let i = 0; i < branch.length; i++) {
    const e = branch[i] as any;
    if (e?.type === "message" && e.message?.role === "assistant") lastAssistantIndex = i;
  }

  for (let index = 0; index < branch.length; index++) {
    const entry = branch[index] as any;
    if (!entry) continue;

    if (entry.type === "custom" && entry.customType === TOGGLE_ENTRY_TYPE && isRecord(entry.data)) {
      if (typeof entry.data.enabled === "boolean") scan.resumeEnabled = entry.data.enabled;
    }

    if (entry.type === "message" && entry.message?.role === "assistant" && Array.isArray(entry.message.content)) {
      for (const part of entry.message.content) {
        if (!isRecord(part)) continue;
        if (part.type !== "toolCall" && part.type !== "tool_call") continue;
        if (firstString(part.name, part.toolName) !== "bg_run") continue;
        const callId = firstString(part.id, part.toolCallId);
        if (callId !== "") argsByCallId.set(callId, part.arguments ?? part.input ?? part.args);
      }
    }

    if (
      entry.type === "message" &&
      entry.message?.role === "toolResult" &&
      entry.message.toolName === "bg_run" &&
      entry.message.isError === false
    ) {
      const info = extractBgRunInfo(entry.message.details);
      if (info && isWatchable(info)) scan.watchable.set(info.taskId, info);
      if (info && isRunning(info)) {
        scan.running.set(info.taskId, {
          taskId: info.taskId,
          name: info.name || info.taskId,
          takeover: coalesceEnabled && inferTakeover(info, entry.message.toolCallId, argsByCallId),
          degraded: false,
        });
        scan.activeIds.add(info.taskId);
      }
    }

    const isCustomNotification = entry.type === "custom_message" && entry.customType === NOTIFICATION_CUSTOM_TYPE;
    const isMessageNotification =
      entry.type === "message" && entry.message?.role === "custom" && entry.message?.customType === NOTIFICATION_CUSTOM_TYPE;
    if (isCustomNotification || isMessageNotification) {
      const details = isCustomNotification ? entry.details : entry.message?.details;
      const content = isCustomNotification ? entry.content : entry.message?.content;
      const id = extractNotificationTaskId(details, content);
      if (id !== "") {
        const record = scan.running.get(id);
        const info = readNotificationTaskInfo(isCustomNotification ? entry : entry.message, id, record?.name || id);
        const parsedTs = typeof entry.timestamp === "string" ? Date.parse(entry.timestamp) : NaN;
        const endedAt = Number.isFinite(parsedTs) && parsedTs > 0 ? parsedTs : nowMs;
        scan.endedTaskIds.add(id);
        // Terminal notifications after the last assistant message are still unread by the model.
        if (index > lastAssistantIndex) {
          scan.unreadEnded.push({ taskId: id, name: info.name, status: info.status, endedAt });
        }
        scan.watchable.delete(id);
        scan.running.delete(id);
        scan.activeIds.delete(id);
      }
    }

    if (entry.type === "custom_message" && entry.customType === STALL_CUSTOM_TYPE) {
      const id = isRecord(entry.details) ? firstString(entry.details.taskId) : "";
      if (id !== "") scan.reportedIds.add(id);
    }

    // A wake already persisted in the branch is final truth: never send it again after restore/reload.
    if (entry.type === "custom_message" && entry.customType === WAKE_CUSTOM_TYPE) {
      const tasks = isRecord(entry.details) && Array.isArray(entry.details.tasks) ? entry.details.tasks : [];
      for (const task of tasks) {
        const id = isRecord(task) ? firstString(task.id, task.taskId) : "";
        if (id === "") continue;
        scan.wokenIds.add(id);
        scan.watchable.delete(id);
        scan.running.delete(id);
        scan.activeIds.delete(id);
      }
    }
  }

  return scan;
}
