// starter-slice1/extensions/xh-resilience/bgTaskInfo.ts
// Reads background-task data out of bg_run results, terminal events and notifications (pure functions), and
// rewrites the completion guidance shown to the model for calls this extension wakes for.

import { firstString, normalizeTerminalStatus, type TaskTerminalStatus } from "./arbiterEvents.ts";
import { isPlainRecord as isRecord } from "./extensionSettings.ts";

// Exact guidance lines from pi-background-tasks 2.6.10 src/core/common.ts deriveCompletionDeliveryGuidance().
const GUIDANCE_WAKE_DISABLED_LINE =
  "Automatic follow-up turn: disabled. The terminal notification will be delivered, but it will not start an agent turn.";
const GUIDANCE_WAKE_DISABLED_ACTION =
  "Next action: automatic wake-up was explicitly disabled; use bg_status/bg_logs only when deliberate monitoring is required, without tight polling.";
const GUIDANCE_WAKE_ENABLED_LINE = "Automatic follow-up turn: enabled.";
const GUIDANCE_WAKE_ENABLED_ACTION =
  "Next action: do not poll or sleep merely to wait; continue only independent useful work, otherwise end this turn and wait for <background-task-notification>.";

export interface BgRunInfo {
  taskId: string;
  name: string;
  /** "" when the result does not name an output file. */
  outputPath: string;
  status?: string;
  isAgent: boolean;
  pid?: number;
  triggerOnCompletion?: boolean;
  notifyOnCompletion?: boolean;
}

export interface TerminalTaskInfo {
  taskId: string;
  name: string;
  status: TaskTerminalStatus;
}

// Rewrite only the two notification-only guidance lines inside text blocks to the notification-and-wake wording.
// Returns a new content array only when both lines were found together in a text block; otherwise undefined
// (caller then returns nothing so Pi leaves the tool result untouched). Non-text/image blocks stay as-is.
export function rewriteBgRunCompletionGuidance(content: unknown): any[] | undefined {
  if (!Array.isArray(content)) return undefined;
  let changed = false;
  const next = content.map((block: any) => {
    if (!isRecord(block) || block.type !== "text" || typeof block.text !== "string") return block;
    const parts = block.text.split(/(\r?\n)/);
    let hasDisabled = false;
    let hasAction = false;
    for (let i = 0; i < parts.length; i += 2) {
      if (parts[i] === GUIDANCE_WAKE_DISABLED_LINE) hasDisabled = true;
      if (parts[i] === GUIDANCE_WAKE_DISABLED_ACTION) hasAction = true;
    }
    if (!hasDisabled || !hasAction) return block;
    let replacedDisabled = false;
    let replacedAction = false;
    for (let i = 0; i < parts.length; i += 2) {
      if (!replacedDisabled && parts[i] === GUIDANCE_WAKE_DISABLED_LINE) {
        parts[i] = GUIDANCE_WAKE_ENABLED_LINE;
        replacedDisabled = true;
      }
      if (!replacedAction && parts[i] === GUIDANCE_WAKE_DISABLED_ACTION) {
        parts[i] = GUIDANCE_WAKE_ENABLED_ACTION;
        replacedAction = true;
      }
    }
    changed = true;
    return { ...block, text: parts.join("") };
  });
  return changed ? next : undefined;
}

function optionalBoolean(value: unknown): boolean | undefined {
  return typeof value === "boolean" ? value : undefined;
}

function optionalPid(value: unknown): number | undefined {
  if (typeof value === "number" && Number.isFinite(value) && value > 0) return value;
  if (typeof value === "string" && /^\d+$/.test(value.trim())) return Number(value.trim());
  return undefined;
}

// bg_run result details (and terminal snapshots) carry { task: { id, name, status, ... } }. outputPath is optional
// here so wake bookkeeping still works when a caller supplies only the fields needed for the wake summary.
export function extractBgRunInfo(details: unknown): BgRunInfo | null {
  if (!isRecord(details)) return null;
  const task = isRecord(details.task) ? details.task : details;
  const taskId = firstString(task.id, task.taskId, details.taskId, details.id);
  if (taskId === "") return null;
  const outputPath = firstString(task.outputPath, task.outputFile, task.logPath, details.outputPath);
  const status = firstString(task.status, details.status) || undefined;
  const name = firstString(task.name, details.name) || taskId;
  const isAgentRaw = task.isAgent !== undefined ? task.isAgent : details.isAgent;
  return {
    taskId,
    name,
    outputPath,
    status,
    isAgent: isAgentRaw === true,
    pid: optionalPid(task.pid !== undefined ? task.pid : details.pid),
    triggerOnCompletion: optionalBoolean(task.triggerOnCompletion !== undefined ? task.triggerOnCompletion : details.triggerOnCompletion),
    notifyOnCompletion: optionalBoolean(task.notifyOnCompletion !== undefined ? task.notifyOnCompletion : details.notifyOnCompletion),
  };
}

/** No status in the result means the task has just been started. */
export function isRunning(info: BgRunInfo): boolean {
  return info.status === undefined || info.status === "running";
}

/** The stall watchdog covers ordinary running tasks with an output file; sub-agent tasks are left alone. */
export function isWatchable(info: BgRunInfo): boolean {
  return info.status === "running" && !info.isAgent && info.outputPath !== "";
}

export function extractTerminalTaskInfo(payload: unknown, fallbackId: string, knownName: string | undefined): TerminalTaskInfo | null {
  let p: any = null;
  try {
    p = payload as any;
  } catch {
    p = null;
  }
  const candidates: any[] = [];
  try {
    if (isRecord(p?.task)) candidates.push(p.task);
    if (isRecord(p?.task?.task)) candidates.push(p.task.task);
    if (isRecord(p)) candidates.push(p);
  } catch {
    // Fall through to the record/id fallback below.
  }
  let id = fallbackId;
  let name = "";
  let rawStatus = "";
  for (const candidate of candidates) {
    try {
      if (id === "") id = firstString(candidate.id, candidate.taskId, p?.taskId, p?.id);
      if (name === "") name = firstString(candidate.name, candidate.taskName);
      if (rawStatus === "") rawStatus = firstString(candidate.status, candidate.state);
    } catch {
      // Ignore throwing getters on malformed payloads and keep scanning.
    }
  }
  if (id === "") return null;
  const taskName = name || knownName || id;
  return { taskId: id, name: taskName, status: normalizeTerminalStatus(rawStatus) };
}

export function readNotificationTaskInfo(message: any, id: string, fallbackName: string): { name: string; status: TaskTerminalStatus } {
  let status: TaskTerminalStatus = "completed";
  let name = fallbackName || id;
  let statusFound = false;
  let nameFound = false;
  try {
    const details = message?.details;
    if (isRecord(details)) {
      const task = isRecord(details.task) ? details.task : details;
      const rawStatus = firstString(task.status, details.status);
      if (rawStatus !== "") {
        status = normalizeTerminalStatus(rawStatus);
        statusFound = true;
      }
      const rawName = firstString(task.name, details.name);
      if (rawName !== "") {
        name = rawName;
        nameFound = true;
      }
    }
    const content = typeof message?.content === "string" ? message.content : typeof message?.message?.content === "string" ? message.message.content : "";
    if (content !== "") {
      if (!statusFound) {
        const statusMatch = /<status>\s*([^<\s]+)\s*<\/status>/.exec(content);
        if (statusMatch?.[1]) status = normalizeTerminalStatus(statusMatch[1].trim());
      }
      if (!nameFound) {
        const nameMatch = /<task-name>\s*([^<]+?)\s*<\/task-name>/.exec(content);
        if (nameMatch?.[1]) name = nameMatch[1].trim();
      }
    }
  } catch {
    // Keep defaults.
  }
  return { name, status };
}
