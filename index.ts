// starter-slice1/extensions/xh-resilience/index.ts
// Resilience extension for Pi 1.10+ (Win11 x64):
// 1. Auto-resume after Pi has fully settled on a network-class model error (agent_settled, never agent_end).
//    Waits 30 / 60 / 120 seconds for attempts 1 / 2 / 3; a successful assistant message resets the count.
// 2. Background-task stall watchdog for ordinary bg_run tasks (every 30 s, default threshold 10 minutes via
//    XH_BG_STALL_MINUTES). One xh_bg_stall per silence segment; output growth starts a new segment.
//    While the model is streaming, a due stall report is held in memory and re-checked at agent_settled; a task that
//    ended meanwhile is dropped instead of reporting stale state.
// 3. Coalesced background-task wake: takeover bg_run in tool_call by mutating event.input.triggerOnCompletion = false
//    in place, match the call to the task id through toolCallId, and send one xh_bg_wake for tasks that finished in
//    the same merge window. XH_BG_COALESCE=off disables takeover; XH_BG_COALESCE_MS tunes the window (cap 15 s).
//    Cleanly taken-over bg_run tool results have their notification-only guidance lines rewritten to the
//    notification-and-wake wording so the model does not switch to foreground polling. If a wake is due while the
//    model is running (ctx.isIdle() === false), the batch is held and re-checked at agent_settled: tasks whose
//    notification is already followed by an assistant message are dropped as already seen.
// 4. /xh-resume [on|off|cancel|status] command (cancel drops only the pending wait); toggle persisted with appendEntry, state rebuilt from session history.

import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { execFile } from "node:child_process";
import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import {
  createArbiter,
  cleanupOldArbiterFiles,
  isValidSessionId,
  taskSeenByModel,
  WAKE_CUSTOM_TYPE,
  RESUME_CUSTOM_TYPE,
  NOTIFICATION_CUSTOM_TYPE,
  type Arbiter,
} from "./arbiter.ts";
import {
  createConfigStore,
  resolveConfig,
  DEFAULT_COALESCE_MS,
  MAX_COALESCE_MS,
  DEFAULT_STALL_MINUTES,
  MAX_SILENT_THRESHOLD_MS as ARBITER_MAX_SILENT_THRESHOLD_MS,
} from "./xhConfig.ts";

const STALL_CUSTOM_TYPE = "xh_bg_stall"; // legacy customType, only read from old session branches
const TOGGLE_ENTRY_TYPE = "xh_resume_toggle";
const TERMINAL_CHANNEL = "pi-background-tasks:terminal:v1";

const RESUME_DELAYS_MS = [30_000, 60_000, 120_000];
const WATCHDOG_INTERVAL_MS = 30_000;
const PROCESS_CHECK_INTERVAL_MS = 30_000;
const PROCESS_QUERY_TIMEOUT_MS = 5_000;
const PROCESS_CPU_ACTIVE_DELTA_SECONDS = 0.5;
const EARLY_TERMINAL_LIMIT = 30;

// Exact guidance lines from pi-background-tasks 2.6.10 src/core/common.ts deriveCompletionDeliveryGuidance().
const GUIDANCE_WAKE_DISABLED_LINE =
  "Automatic follow-up turn: disabled. The terminal notification will be delivered, but it will not start an agent turn.";
const GUIDANCE_WAKE_DISABLED_ACTION =
  "Next action: automatic wake-up was explicitly disabled; use bg_status/bg_logs only when deliberate monitoring is required, without tight polling.";
const GUIDANCE_WAKE_ENABLED_LINE = "Automatic follow-up turn: enabled.";
const GUIDANCE_WAKE_ENABLED_ACTION =
  "Next action: do not poll or sleep merely to wait; continue only independent useful work, otherwise end this turn and wait for <background-task-notification>.";

export interface FileStat {
  size: number;
  mtimeMs: number;
}

type TimerHandle = any;

export interface ProcessSample {
  /** Total CPU seconds (kernel + user) of the task process and all its descendants. */
  cpuSeconds: number;
  readBytes: number;
  writeBytes: number;
}

export type ProcessQuery = (rootPid: number) => ProcessSample | null | undefined | Promise<ProcessSample | null | undefined>;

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

interface BgTaskInfo {
  taskId: string;
  name: string;
  outputPath: string;
  status?: string;
  isAgent: boolean;
  pid?: number;
}

interface BgRunInfo {
  taskId: string;
  name: string;
  outputPath: string;
  status?: string;
  isAgent: boolean;
  pid?: number;
  triggerOnCompletion?: boolean;
  notifyOnCompletion?: boolean;
}

type TerminalTaskStatus = "completed" | "failed" | "killed";

interface WakeTask {
  id: string;
  name: string;
  status: TerminalTaskStatus;
  /** Internal: when this task ended, used for coalescedMs after a busy-deferred batch is sent at settle. */
  endedAt?: number;
}

interface TerminalTaskInfo {
  taskId: string;
  name: string;
  status: TerminalTaskStatus;
}

interface RunningBgTask {
  taskId: string;
  name: string;
  /** true when XH took responsibility for waking the model for this bg_run call. */
  takeover: boolean;
  /** true when takeover bookkeeping hit an error and must fall back to an immediate wake. */
  degraded: boolean;
}

interface PendingTakeover {
  fallback: boolean;
}

interface WatchState {
  taskId: string;
  name: string;
  outputPath: string;
  pid?: number;
  lastStat: FileStat | null;
  lastChangeAt: number;
  reported: boolean;
  pendingStall?: { minutes: number; silentMs: number } | null;
  /** Silence judgment layers (Batch 7 section 8). */
  declaredMinutes?: number;
  maxOutputGapMs: number;
  lastOutputAt: number | null;
  stuckSegments: number;
  probeSeq: number;
  probing: boolean;
  probeTimer: TimerHandle;
  probeFirst: ProcessSample | null;
  pendingReport: { minutes: number; silentMs: number; thresholdMs: number } | null;
}

// ---------------------------------------------------------------------------
// Network / model error classification
// Kept in sync with web-ui/src/harness/displayParsers.ts (no cross-directory import).
// ---------------------------------------------------------------------------

const HTTP_STATUS_PATTERNS: RegExp[] = [
  /\b(?:status(?:\s*code)?|http(?:\/\d(?:\.\d)?)?|error\s*code|code)\s*[:=]?\s*([45]\d\d)\b/i,
  /\b([45]\d\d)\s+(?:bad request|unauthorized|forbidden|not found|method not allowed|request timeout|conflict|payload too large|unsupported media type|unprocessable|too many requests|internal server error|bad gateway|service unavailable|gateway timeout)\b/i,
  /^\s*(?:error\s*[:\-]?\s*)?([45]\d\d)\b/,
];

export function modelErrorHttpStatus(text: string): number | undefined {
  for (const pattern of HTTP_STATUS_PATTERNS) {
    const match = pattern.exec(text);
    if (match === null) continue;
    const status = Number(match[1]);
    if (Number.isFinite(status)) return status;
  }
  return undefined;
}

const NON_NETWORK_ERROR_PATTERN = /authentication|unauthori[sz]ed|invalid[ _-]?api[ _-]?key|api key[^\n]*(?:invalid|missing|required)|permission denied|insufficient[_ ]permission|forbidden|not configured|no auth(?:entication)?|login required|bad request|invalid[_ ]request(?:[_ ]error)?|context[_ ]length|maximum context|model[^\n]*not found|unknown model|unsupported model|insufficient[_ ]quota|quota exceeded|credit balance|billing/i;

const NETWORK_ERROR_PATTERN = /connection (?:error|reset|refused|closed|aborted|terminated|failed|timed out)|connectionerror|econnreset|econnrefused|etimedout|enotfound|eai_again|epipe|ehostunreach|enetunreach|socket hang up|fetch failed|network (?:error|is unreachable|unreachable|timeout)|net::err_|und_err_|other side closed|premature close|stream (?:closed|ended)|getaddrinfo|dns|tls|ssl|certificate|timed out|timeout|offline|disconnected/i;

export function isNetworkModelErrorText(text: string): boolean {
  const raw = text.trim();
  if (raw === "") return false;
  const status = modelErrorHttpStatus(raw);
  if (status !== undefined) {
    if (status === 408 || status === 429 || (status >= 500 && status <= 599)) return true;
    if (status >= 400 && status <= 499) return false;
  }
  if (NON_NETWORK_ERROR_PATTERN.test(raw)) return false;
  return NETWORK_ERROR_PATTERN.test(raw);
}

// ---------------------------------------------------------------------------
// Small helpers
// ---------------------------------------------------------------------------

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

export function resolveStallThresholdMs(env: Record<string, string | undefined> = process.env): number {
  const raw = env?.XH_BG_STALL_MINUTES;
  const minutes = typeof raw === "string" && raw.trim() !== "" ? Number(raw) : NaN;
  // 0 minutes disables the watchdog (Batch 7 section 8); legacy positive values keep working.
  if (Number.isFinite(minutes) && minutes === 0) return 0;
  if (Number.isFinite(minutes) && minutes > 0 && minutes <= 1440) return minutes * 60_000;
  return DEFAULT_STALL_MINUTES * 60_000;
}

export function resolveCoalesceEnabled(env: Record<string, string | undefined> = process.env): boolean {
  const raw = env?.XH_BG_COALESCE;
  return !(typeof raw === "string" && raw.trim().toLowerCase() === "off");
}

export function resolveCoalesceMs(env: Record<string, string | undefined> = process.env): number {
  const raw = env?.XH_BG_COALESCE_MS;
  const value = typeof raw === "string" && raw.trim() !== "" ? Number(raw) : NaN;
  if (!Number.isFinite(value) || value <= 0) return DEFAULT_COALESCE_MS;
  return Math.min(Math.max(1, Math.floor(value)), MAX_COALESCE_MS);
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

function isSuccessfulAssistant(message: any): boolean {
  if (!message || message.role !== "assistant") return false;
  const stopReason = message.stopReason;
  if (typeof stopReason !== "string" || stopReason === "") return false;
  return stopReason !== "error" && stopReason !== "aborted" && stopReason !== "pending" && stopReason !== "deferred";
}

export function countResumeAttempts(branch: unknown[]): number {
  let count = 0;
  for (let i = branch.length - 1; i >= 0; i--) {
    const entry = branch[i] as any;
    if (!entry) continue;
    if (entry.type === "message") {
      const message = entry.message;
      if (message?.role === "assistant" && isSuccessfulAssistant(message)) break;
    }
    if (entry.type === "custom_message" && entry.customType === RESUME_CUSTOM_TYPE) count += 1;
  }
  return count;
}

function findLastAssistant(branch: unknown[]): { entry: any; message: any } | null {
  for (let i = branch.length - 1; i >= 0; i--) {
    const entry = branch[i] as any;
    if (entry?.type === "message" && entry.message?.role === "assistant") {
      return { entry, message: entry.message };
    }
  }
  return null;
}

function assistantErrorText(message: any): string {
  const raw = typeof message?.errorMessage === "string" ? message.errorMessage.trim() : "";
  if (raw !== "") return raw;
  const parts = Array.isArray(message?.content)
    ? message.content
    : typeof message?.content === "string"
      ? [{ type: "text", text: message.content }]
      : [];
  const text = parts
    .filter((part: any) => part?.type === "text" && typeof part.text === "string")
    .map((part: any) => part.text)
    .join("")
    .trim();
  return text !== "" ? text : "未知错误";
}

function errorTimestamp(entry: any, message: any, fallback: number): number {
  if (typeof message?.timestamp === "number" && Number.isFinite(message.timestamp) && message.timestamp > 0) {
    return message.timestamp;
  }
  if (typeof entry?.timestamp === "string") {
    const parsed = Date.parse(entry.timestamp);
    if (Number.isFinite(parsed)) return parsed;
  }
  if (typeof entry?.timestamp === "number" && Number.isFinite(entry.timestamp) && entry.timestamp > 0) {
    return entry.timestamp;
  }
  return fallback;
}

function extractBgRunTask(details: unknown): BgTaskInfo | null {
  if (!isRecord(details)) return null;
  const task = isRecord(details.task) ? details.task : details;
  const taskId = firstString(task.id, task.taskId, details.taskId, details.id);
  const outputPath = firstString(task.outputPath, task.outputFile, task.logPath, details.outputPath);
  if (taskId === "" || outputPath === "") return null;
  const status = firstString(task.status, details.status) || undefined;
  const name = firstString(task.name, details.name) || taskId;
  const isAgentRaw = task.isAgent !== undefined ? task.isAgent : details.isAgent;
  const pidRaw = task.pid !== undefined ? task.pid : details.pid;
  const pid = typeof pidRaw === "number" && Number.isFinite(pidRaw) && pidRaw > 0 ? pidRaw : typeof pidRaw === "string" && /^\d+$/.test(pidRaw.trim()) ? Number(pidRaw.trim()) : undefined;
  return { taskId, name, outputPath, status, isAgent: isAgentRaw === true, pid };
}

function extractNotificationTaskId(details: unknown, content?: unknown): string {
  if (isRecord(details)) {
    const task = isRecord(details.task) ? details.task : details;
    const id = firstString(task.id, task.taskId);
    if (id !== "") return id;
  }
  if (typeof content === "string") {
    const match = /<task-id>\s*([^<\s]+)\s*<\/task-id>/.exec(content);
    if (match && match[1]) return match[1].trim();
  }
  return "";
}

function optionalBoolean(value: unknown): boolean | undefined {
  return typeof value === "boolean" ? value : undefined;
}

// bg_run result details (and terminal snapshots) carry { task: { id, name, status, ... } }. outputPath is optional
// here so wake bookkeeping still works when a caller supplies only the fields needed for the wake summary.
function extractBgRunInfo(details: unknown): BgRunInfo | null {
  if (!isRecord(details)) return null;
  const task = isRecord(details.task) ? details.task : details;
  const taskId = firstString(task.id, task.taskId, details.taskId, details.id);
  if (taskId === "") return null;
  const outputPath = firstString(task.outputPath, task.outputFile, task.logPath, details.outputPath);
  const status = firstString(task.status, details.status) || undefined;
  const name = firstString(task.name, details.name) || taskId;
  const isAgentRaw = task.isAgent !== undefined ? task.isAgent : details.isAgent;
  const pidRaw = task.pid !== undefined ? task.pid : details.pid;
  const pid = typeof pidRaw === "number" && Number.isFinite(pidRaw) && pidRaw > 0 ? pidRaw : typeof pidRaw === "string" && /^\d+$/.test(pidRaw.trim()) ? Number(pidRaw.trim()) : undefined;
  return {
    taskId,
    name,
    outputPath,
    status,
    isAgent: isAgentRaw === true,
    pid,
    triggerOnCompletion: optionalBoolean(task.triggerOnCompletion !== undefined ? task.triggerOnCompletion : details.triggerOnCompletion),
    notifyOnCompletion: optionalBoolean(task.notifyOnCompletion !== undefined ? task.notifyOnCompletion : details.notifyOnCompletion),
  };
}

function extractTerminalTaskInfo(payload: unknown, fallbackId: string, record: RunningBgTask | undefined): TerminalTaskInfo | null {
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
  const taskName = name || record?.name || id;
  return { taskId: id, name: taskName, status: normalizeTerminalStatus(rawStatus) };
}

function normalizeTerminalStatus(raw: string | undefined): TerminalTaskStatus {
  if (raw === "completed" || raw === "failed" || raw === "killed") return raw;
  if (raw === "cancelled" || raw === "canceled") return "killed";
  return "failed";
}

function sameStat(a: FileStat | null, b: FileStat | null): boolean {
  if (a === null && b === null) return true;
  if (a === null || b === null) return false;
  return a.size === b.size && a.mtimeMs === b.mtimeMs;
}

function defaultStatFile(filePath: string): FileStat | null {
  try {
    const stat = fs.statSync(filePath);
    return { size: stat.size, mtimeMs: stat.mtimeMs };
  } catch {
    return null;
  }
}

// ---------------------------------------------------------------------------
// Extension core (exported for tests with injectable clock / fs / timers)
// ---------------------------------------------------------------------------


// ---------------------------------------------------------------------------
// Default process-tree sampler (Windows Win32_Process via PowerShell, 5 s timeout)
/** True when a process with this pid exists (EPERM means it exists but belongs to someone else). */
function defaultIsProcessAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error: any) {
    return error?.code === "EPERM";
  }
}

// Tests always inject deps.queryProcessTree and never launch PowerShell.
// ---------------------------------------------------------------------------

const PROCESS_QUERY_SCRIPT = [
  "$ErrorActionPreference = 'SilentlyContinue'",
  "$items = Get-CimInstance Win32_Process | Select-Object ProcessId,ParentProcessId,KernelModeTime,UserModeTime,ReadTransferCount,WriteTransferCount",
  "if ($null -eq $items) { '[]' } else { $items | ConvertTo-Json -Compress -Depth 3 }",
].join("; ");

function execFileSample(exe: string, args: string[]): Promise<string | null> {
  return new Promise((resolve) => {
    try {
      execFile(
        exe,
        args,
        { timeout: PROCESS_QUERY_TIMEOUT_MS, windowsHide: true, maxBuffer: 16 * 1024 * 1024 },
        (error: any, stdout: any) => {
          if (error) {
            resolve(null);
            return;
          }
          resolve(typeof stdout === "string" ? stdout : String(stdout ?? ""));
        },
      );
    } catch {
      resolve(null);
    }
  });
}

export function summarizeProcessTree(rows: unknown, rootPid: number): ProcessSample | null {
  if (!Number.isFinite(rootPid) || rootPid <= 0) return null;
  let list: any[];
  if (Array.isArray(rows)) list = rows;
  else if (isRecord(rows)) list = [rows];
  else return null;
  const children = new Map<number, any[]>();
  const byPid = new Map<number, any>();
  for (const row of list) {
    if (!isRecord(row)) continue;
    const pid = Number(row.ProcessId ?? row.pid);
    if (!Number.isFinite(pid)) continue;
    byPid.set(pid, row);
    const ppid = Number(row.ParentProcessId ?? row.ppid);
    if (!Number.isFinite(ppid)) continue;
    const arr = children.get(ppid) ?? [];
    arr.push(row);
    children.set(ppid, arr);
  }
  if (!byPid.has(rootPid)) return null;
  let cpuSeconds = 0;
  let readBytes = 0;
  let writeBytes = 0;
  const seen = new Set<number>();
  const queue: any[] = [byPid.get(rootPid)];
  while (queue.length > 0) {
    const row = queue.shift();
    const pid = Number(row.ProcessId ?? row.pid);
    if (seen.has(pid)) continue;
    seen.add(pid);
    const kernel = Number(row.KernelModeTime ?? 0) || 0;
    const user = Number(row.UserModeTime ?? 0) || 0;
    cpuSeconds += (kernel + user) / 10_000_000; // Win32_Process CPU times are in 100 ns units
    readBytes += Number(row.ReadTransferCount ?? 0) || 0;
    writeBytes += Number(row.WriteTransferCount ?? 0) || 0;
    for (const child of children.get(pid) ?? []) {
      const childPid = Number(child.ProcessId ?? child.pid);
      if (!seen.has(childPid)) queue.push(child);
    }
  }
  return { cpuSeconds, readBytes, writeBytes };
}

/** Default sampler: query Win32_Process once and sum the root pid plus every descendant. */
export async function defaultQueryProcessTree(rootPid: number): Promise<ProcessSample | null> {
  if (process.platform !== "win32") return null;
  if (!Number.isFinite(rootPid) || rootPid <= 0) return null;
  const args = ["-NoProfile", "-NonInteractive", "-Command", PROCESS_QUERY_SCRIPT];
  const raw = (await execFileSample("pwsh.exe", args)) ?? (await execFileSample("powershell.exe", args));
  if (raw === null) return null;
  const text = raw.trim();
  if (text === "") return null;
  try {
    const parsed = JSON.parse(text);
    return summarizeProcessTree(parsed, rootPid);
  } catch {
    return null;
  }
}

// ---------------------------------------------------------------------------
// Extension core (exported for tests with injectable clock / fs / timers)
// ---------------------------------------------------------------------------

export function createXhResilience(pi: ExtensionAPI, deps: ResilienceDeps = {}): void {
  const now = deps.now ?? (() => Date.now());
  const scheduleTimeout = deps.setTimeout ?? ((fn: () => void, ms: number) => globalThis.setTimeout(fn, ms));
  const cancelTimeout = deps.clearTimeout ?? ((handle: TimerHandle) => globalThis.clearTimeout(handle));
  const scheduleInterval = deps.setInterval ?? ((fn: () => void, ms: number) => globalThis.setInterval(fn, ms));
  const cancelInterval = deps.clearInterval ?? ((handle: TimerHandle) => globalThis.clearInterval(handle));
  const statFile = deps.statFile ?? defaultStatFile;
  const env = deps.env ?? process.env;
  const queryProcessTree: ProcessQuery = deps.queryProcessTree ?? defaultQueryProcessTree;
  const isProcessAlive = deps.isProcessAlive ?? defaultIsProcessAlive;
  const piAgentRoot = deps.piAgentRoot ?? path.join(os.homedir(), ".pi", "agent");
  const log = (message: string): void => {
    try {
      if (deps.log) deps.log(message);
      else console.warn(message);
    } catch {
      // Logging must never throw into Pi's event bus.
    }
  };
  // Legacy/minimal test hosts without registerTool keep everything in memory so ~/.pi is never touched.
  const filesEnabledForConfig = deps.piAgentRoot !== undefined || typeof (pi as any)?.registerTool === "function";
  const configStore = createConfigStore({
    piAgentRoot,
    env,
    now: () => safeNowMs(),
    log,
    filesEnabled: filesEnabledForConfig,
  });

  let enabled = true;
  let shuttingDown = false;
  let resumeAttempts = 0;
  let resumeTimer: TimerHandle = null;
  let watchdogTimer: TimerHandle = null;
  let coalesceTimer: TimerHandle = null;
  let coalesceFirstEndAt: number | null = null;
  let restoreCheckTimer: TimerHandle = null;
  let hostRunActive = false;
  let activeCtx: ExtensionContext | undefined;

  // Effective configuration (reloaded at before_agent_start and agent_settled when the user file mtime changes).
  let coalesceEnabled = resolveCoalesceEnabled(env);
  let coalesceMs = DEFAULT_COALESCE_MS;
  let stallBaseMinutes = DEFAULT_STALL_MINUTES;
  let stallThresholdMs = DEFAULT_STALL_MINUTES * 60_000;
  let stallGapFactor = 3;
  let stallProcessCheck = true;
  let stallEscalate = true;
  let maxAutoTurns = 6;
  let resumeMax = 3;

  function applyEffective(effective: any): void {
    coalesceEnabled = resolveCoalesceEnabled(env);
    coalesceMs = Math.max(1000, Math.round(Number(effective.coalesceSeconds.value) * 1000));
    stallBaseMinutes = Number(effective.stallBaseMinutes.value);
    stallThresholdMs = Math.round(stallBaseMinutes * 60_000);
    stallGapFactor = Number(effective.stallGapFactor.value);
    stallProcessCheck = effective.stallProcessCheck.value === true;
    stallEscalate = effective.stallEscalate.value === true;
    maxAutoTurns = Number(effective.maxAutoTurns.value);
    resumeMax = Number(effective.resumeAttempts.value);
  }
  applyEffective(configStore.resolved());

  const watches = new Map<string, WatchState>();
  const pendingTakeovers = new Map<string, PendingTakeover>();
  const runningTasks = new Map<string, RunningBgTask>();
  const earlyTerminals = new Map<string, TerminalTaskInfo>();
  const activeBgTasks = new Set<string>();
  let arbiter: Arbiter = createArbiter({
    now: safeNowMs,
    setTimeout: scheduleTimeout,
    clearTimeout: cancelTimeout,
    sendMessage: (message: any, options: any) => pi.sendMessage(message, options),
    piAgentRoot,
    log,
    isBusy: () => isSessionBusy(),
    getRunningBgTasks: () => activeBgTasks.size,
    isStallFresh: (event) => {
      const watch = watches.get(event.taskId);
      if (event.restoredFromState) {
        // Batch 8: a stall persisted in the state file has no output snapshot; trust the state file unless the
        // task is known to be running and its output file already changed since this restore.
        if (!watch) return true;
        const currentNow = statFile(watch.outputPath);
        if (!sameStat(currentNow, watch.lastStat)) return false;
        return true;
      }
      if (!watch) return false;
      const current = statFile(watch.outputPath);
      if (!sameStat(current, event.observedStat ?? null)) return false;
      if (watch.lastChangeAt > event.detectedAt) return false;
      return true;
    },
  });
  arbiter.setLimits({ maxAutoTurns });

  function safeNowMs(): number {
    try {
      const value = now();
      if (typeof value === "number" && Number.isFinite(value)) return value;
    } catch {
      // Fall through to a wall clock so a clock failure cannot suppress a wake.
    }
    try {
      return Date.now();
    } catch {
      return 0;
    }
  }

  function branchOf(ctx: ExtensionContext | undefined): any[] {
    const branch = (ctx as any)?.sessionManager?.getBranch?.();
    return Array.isArray(branch) ? branch : [];
  }

  function sessionIdOf(ctx: ExtensionContext | undefined): string | null {
    try {
      const raw = (ctx as any)?.sessionManager?.getSessionId?.();
      if (isValidSessionId(raw)) return raw;
    } catch {
      // Ignore malformed session manager.
    }
    try {
      const raw = (ctx as any)?.sessionId;
      if (isValidSessionId(raw)) return raw;
    } catch {
      // Ignore.
    }
    return null;
  }

  function updateStatus(ctx: ExtensionContext | undefined): void {
    const label = "自动续跑: " + (enabled ? "开启" : "关闭");
    const ui = (ctx as any)?.ui;
    try {
      ui?.setStatus?.("xh_resume", label);
    } catch {
      // UI is optional (headless / tests).
    }
  }

  function notify(ctx: ExtensionContext | undefined, message: string, level: "info" | "warning" = "info"): void {
    const ui = (ctx as any)?.ui;
    try {
      ui?.notify?.(message, level);
    } catch {
      // UI is optional.
    }
  }

  function cancelResumeTimer(): void {
    if (resumeTimer !== null) {
      cancelTimeout(resumeTimer);
      resumeTimer = null;
    }
  }

  function cancelCoalesceTimer(): void {
    if (coalesceTimer !== null) {
      try {
        cancelTimeout(coalesceTimer);
      } catch {
        // Ignore injected timer handles that fail to clear.
      }
      coalesceTimer = null;
    }
  }

  function stopWatchdogTimer(): void {
    if (watchdogTimer !== null) {
      cancelInterval(watchdogTimer);
      watchdogTimer = null;
    }
  }

  function ensureWatchdogTimer(): void {
    if (watchdogTimer !== null || watches.size === 0 || shuttingDown) return;
    if (stallBaseMinutes <= 0) return;
    watchdogTimer = scheduleInterval(runWatchdogCheck, WATCHDOG_INTERVAL_MS);
    unrefTimer(watchdogTimer);
  }

  function isSessionBusy(): boolean {
    if (hostRunActive) return true;
    const ctx = activeCtx as any;
    if (ctx && typeof ctx.isIdle === "function") {
      try {
        return ctx.isIdle() === false;
      } catch {
        return false;
      }
    }
    return false;
  }

  function cancelRestoreCheck(): void {
    if (restoreCheckTimer !== null) {
      try {
        cancelTimeout(restoreCheckTimer);
      } catch {
        // Ignore injected timer handles that fail to clear.
      }
      restoreCheckTimer = null;
    }
  }

  // Batch 8: after session restore, a non-empty pending queue gets one catch-up check within 30 s (the next
  // watchdog check period). While the session is busy the check repeats once per period; paused reasons
  // (ask / budget / gate) wait for their own events instead of polling.
  function scheduleRestoreCheck(): void {
    cancelRestoreCheck();
    if (shuttingDown || arbiter.getQueueLength() === 0) return;
    try {
      restoreCheckTimer = scheduleTimeout(() => {
        restoreCheckTimer = null;
        if (shuttingDown) return;
        try {
          pumpArbiter();
          if (!shuttingDown && arbiter.getQueueLength() > 0 && arbiter.getPaused() === null && isSessionBusy()) {
            scheduleRestoreCheck();
          }
        } catch {
          // Never throw from a timer callback.
        }
      }, WATCHDOG_INTERVAL_MS);
      unrefTimer(restoreCheckTimer);
    } catch {
      restoreCheckTimer = null;
      pumpArbiter();
    }
  }

  function pumpArbiter(): void {
    const branch = branchOf(activeCtx);
    arbiter.pump(activeCtx, branch);
    if (arbiter.getQueueLength() === 0) {
      cancelCoalesceTimer();
      coalesceFirstEndAt = null;
      cancelRestoreCheck();
    }
  }

  function reloadConfig(forceRewriteSchema = false): void {
    try {
      const changed = configStore.maybeReload();
      if (forceRewriteSchema) configStore.rewriteSchema();
      if (!changed && !forceRewriteSchema) return;
      applyEffective(configStore.resolved());
      arbiter.setLimits({ maxAutoTurns });
      if (stallBaseMinutes <= 0) stopWatchdogTimer();
      else ensureWatchdogTimer();
    } catch (err) {
      log("[xh-resilience] 重读配置失败，沿用上一轮生效值：" + (err instanceof Error ? err.message : String(err)));
    }
  }

  // --- Stall watchdog: layered silence judgment (Batch 7 section 8) ---------

  function cancelProbe(watch: WatchState): void {
    watch.probeSeq += 1;
    watch.probing = false;
    watch.probeFirst = null;
    watch.pendingReport = null;
    if (watch.probeTimer !== null) {
      try {
        cancelTimeout(watch.probeTimer);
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

  function addWatch(task: BgTaskInfo, ctx: ExtensionContext | undefined, reported = false): void {
    if (watches.has(task.taskId)) return;
    const baseCwd = ctx?.cwd || process.cwd();
    const outputPath = path.resolve(baseCwd, task.outputPath);
    watches.set(task.taskId, {
      taskId: task.taskId,
      name: task.name || task.taskId,
      outputPath,
      pid: task.pid,
      lastStat: statFile(outputPath),
      lastChangeAt: safeNowMs(),
      reported,
      pendingStall: null,
      declaredMinutes: undefined,
      maxOutputGapMs: 0,
      lastOutputAt: null,
      stuckSegments: reported ? 1 : 0,
      probeSeq: 0,
      probing: false,
      probeTimer: null,
      probeFirst: null,
      pendingReport: null,
    });
    ensureWatchdogTimer();
  }

  function stallThresholdFor(watch: WatchState): number {
    if (stallBaseMinutes <= 0) return 0;
    if (watch.declaredMinutes !== undefined) {
      return Math.min(ARBITER_MAX_SILENT_THRESHOLD_MS, watch.declaredMinutes * 60_000);
    }
    const baseMs = stallBaseMinutes * 60_000;
    const learnedMs = watch.maxOutputGapMs * stallGapFactor;
    return Math.min(ARBITER_MAX_SILENT_THRESHOLD_MS, Math.max(baseMs, learnedMs));
  }

  function normalizeSample(value: unknown): ProcessSample | null {
    if (!isRecord(value)) return null;
    const cpuSeconds = Number(value.cpuSeconds);
    const readBytes = Number(value.readBytes);
    const writeBytes = Number(value.writeBytes);
    if (!Number.isFinite(cpuSeconds) || !Number.isFinite(readBytes) || !Number.isFinite(writeBytes)) return null;
    return { cpuSeconds, readBytes, writeBytes };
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
            cancelTimeout(timeoutHandle);
          } catch {
            // Ignore.
          }
          timeoutHandle = null;
        }
        resolve(value);
      };
      let raw: any;
      try {
        raw = queryProcessTree(pid);
      } catch {
        finish(null);
        return;
      }
      if (raw && typeof raw.then === "function") {
        try {
          timeoutHandle = scheduleTimeout(() => {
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

  function finishStallReport(watch: WatchState, pending: { minutes: number; silentMs: number; thresholdMs: number }): void {
    if (shuttingDown) return;
    if (watches.get(watch.taskId) !== watch) return;
    watch.pendingReport = null;
    watch.stuckSegments += 1;
    if (stallEscalate && watch.stuckSegments >= 2) {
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
      detectedAt: safeNowMs(),
      observedStat: watch.lastStat,
    });
    pumpArbiter();
  }

  function stillCurrent(watch: WatchState, seq: number): boolean {
    return !shuttingDown && watches.get(watch.taskId) === watch && watch.probeSeq === seq;
  }

  async function secondProbePhase(
    watch: WatchState,
    seq: number,
    pending: { minutes: number; silentMs: number; thresholdMs: number },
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
      watch.lastChangeAt = safeNowMs();
      watch.reported = false;
      watch.pendingReport = null;
      return;
    }
    finishStallReport(watch, pending);
  }

  function startProcessProbe(
    watch: WatchState,
    pending: { minutes: number; silentMs: number; thresholdMs: number },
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
        watch.probeTimer = scheduleTimeout(() => {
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
    if (shuttingDown) return;
    if (stallBaseMinutes <= 0) return;
    const current = safeNowMs();
    for (const watch of [...watches.values()]) {
      const stat = statFile(watch.outputPath);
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
        watch.pendingReport = null;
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
      watch.pendingReport = pending;
      if (stallProcessCheck && typeof watch.pid === "number" && Number.isFinite(watch.pid) && watch.pid > 0) {
        startProcessProbe(watch, pending);
        continue;
      }
      finishStallReport(watch, pending);
    }
  }


  // --- Unified background-task wake (events are queued and merged by the arbiter) --------

  function rememberEarlyTerminal(info: TerminalTaskInfo): void {
    earlyTerminals.set(info.taskId, info);
    if (earlyTerminals.size > EARLY_TERMINAL_LIMIT) {
      const oldest = earlyTerminals.keys().next().value;
      if (oldest !== undefined) earlyTerminals.delete(oldest);
    }
  }

  function scheduleWakeTimer(): void {
    if (shuttingDown || arbiter.getQueueLength() === 0) return;
    const current = safeNowMs();
    const first = coalesceFirstEndAt ?? current;
    coalesceFirstEndAt = first;
    const target = Math.min(current + coalesceMs, first + MAX_COALESCE_MS);
    const delay = Math.max(0, target - current);
    cancelCoalesceTimer();
    if (delay <= 0) {
      coalesceFirstEndAt = null;
      pumpArbiter();
      return;
    }
    try {
      coalesceTimer = scheduleTimeout(() => {
        coalesceTimer = null;
        coalesceFirstEndAt = null;
        try {
          pumpArbiter();
        } catch {
          // Never throw from a timer callback.
        }
      }, delay);
      unrefTimer(coalesceTimer);
    } catch {
      coalesceTimer = null;
      coalesceFirstEndAt = null;
      // Timer lost: fall back to an immediate wake rather than waiting forever.
      pumpArbiter();
    }
  }

  function maybePumpIfNoRunning(): void {
    if (runningTasks.size === 0 && arbiter.getQueueLength() > 0) pumpArbiter();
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
            endedAt: safeNowMs(),
          });
          if (!isSessionBusy()) pumpArbiter();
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
    const at = safeNowMs();
    arbiter.enqueueTerminal({
      taskId: info.taskId,
      name: info.name || record.name || info.taskId,
      status: info.status,
      endedAt: at,
    });
    if (coalesceFirstEndAt === null) coalesceFirstEndAt = at;
    if (isSessionBusy()) {
      // Model is running: stay in the arbiter queue until agent_settled. While other tasks still run the
      // legacy merge-window timer is kept (it only flushes without sending); once nothing else is running
      // the window is dropped and the queued batch waits for settle.
      if (record.degraded || runningTasks.size === 0) {
        cancelCoalesceTimer();
        coalesceFirstEndAt = null;
      } else {
        scheduleWakeTimer();
      }
      return;
    }
    if (shuttingDown) return;
    if (record.degraded || runningTasks.size === 0) {
      pumpArbiter();
      return;
    }
    scheduleWakeTimer();
  }

  function emergencyWakeFallback(): void {
    // Last resort: wake for every tracked taken-over running task that has not been woken yet.
    try {
      const at = safeNowMs();
      for (const record of [...runningTasks.values()]) {
        if (!record.takeover || arbiter.hasWoken(record.taskId)) continue;
        try {
          stopWatch(record.taskId);
        } catch {
          // Ignore watchdog cleanup errors.
        }
        runningTasks.delete(record.taskId);
        earlyTerminals.delete(record.taskId);
        activeBgTasks.delete(record.taskId);
        arbiter.enqueueTerminal({ taskId: record.taskId, name: record.name || record.taskId, status: "failed", endedAt: at });
      }
      arbiter.onActivityChanged();
      pumpArbiter();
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
      try {
        stopWatch(id);
      } catch {
        // Watchdog cleanup must not block the wake path.
      }
      activeBgTasks.delete(id);
    }
    if (!coalesceEnabled) {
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
      parsed = extractTerminalTaskInfo(payload, id, recordBefore);
      if (!parsed) {
        // Malformed/unreadable terminal payload: prefer an extra immediate wake over losing the notification.
        emergencyWakeFallback();
        return;
      }
      processTerminalTask(parsed);
      arbiter.onActivityChanged();
    } catch {
      // Fallback: immediate wake for this task (if it was taken over) plus anything already batched.
      try {
        emergencyWakeFallback();
      } catch {
        // Never throw from the event bus listener.
      }
    }
  }

  // Returns true only when this bg_run result belongs to a cleanly taken-over call (pending record present,
  // not degraded) and a task id was read from the result; the guidance rewrite uses this exact condition.
  function trackBgRunResult(result: any): boolean {
    if (!coalesceEnabled) return false;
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
      activeBgTasks.delete(info.taskId);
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

  function handleNotificationForBackgroundTask(id: string, message?: any): void {
    if (id === "") return;
    try {
      stopWatch(id);
    } catch {
      // Ignore watchdog cleanup errors.
    }
    activeBgTasks.delete(id);
    if (!coalesceEnabled) {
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
      let status: TerminalTaskStatus = "completed";
      let name = record.name || id;
      try {
        const details = message?.details;
        if (isRecord(details)) {
          status = normalizeTerminalStatus(firstString(details.status) || undefined);
          name = firstString(details.name) || name;
        } else if (typeof message?.content === "string") {
          const statusMatch = /<status>\s*([^<\s]+)\s*<\/status>/.exec(message.content);
          if (statusMatch?.[1]) status = normalizeTerminalStatus(statusMatch[1].trim());
          const nameMatch = /<task-name>\s*([^<]+?)\s*<\/task-name>/.exec(message.content);
          if (nameMatch?.[1]) name = nameMatch[1].trim();
        }
      } catch {
        // Keep defaults.
      }
      runningTasks.delete(id);
      processTerminalTask({ taskId: id, name, status });
      arbiter.onActivityChanged();
      return;
    }
    runningTasks.delete(id);
    maybePumpIfNoRunning();
    arbiter.onActivityChanged();
  }

  function readNotificationTaskInfo(message: any, id: string, fallbackName: string): { name: string; status: TerminalTaskStatus } {
    let status: TerminalTaskStatus = "completed";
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

  function inferRestoredTakeover(info: BgRunInfo, toolCallId: unknown, argsByCallId: Map<string, any>): boolean {
    if (!coalesceEnabled) return false;
    if (info.triggerOnCompletion === true) return false;
    const callId = firstString(toolCallId);
    const args = callId !== "" ? argsByCallId.get(callId) : undefined;
    if (isRecord(args) && args.triggerOnCompletion === false) return false;
    return true;
  }

  function restore(ctx: ExtensionContext | undefined): void {
    shuttingDown = false;
    hostRunActive = false;
    activeCtx = ctx ?? activeCtx;
    cancelResumeTimer();
    stopWatchdogTimer();
    cancelCoalesceTimer();
    cancelRestoreCheck();
    coalesceFirstEndAt = null;
    watches.clear();
    pendingTakeovers.clear();
    runningTasks.clear();
    earlyTerminals.clear();
    activeBgTasks.clear();

    const branch = branchOf(ctx);
    // Config schema is rewritten on session_start; user values are still re-read via mtime check.
    reloadConfig(true);

    const sid = sessionIdOf(ctx);
    if (sid !== null) {
      try {
        cleanupOldArbiterFiles(piAgentRoot, safeNowMs(), log);
      } catch {
        // Cleanup failure must never block session restore.
      }
    }

    let nextEnabled = true;
    const active = new Map<string, BgTaskInfo>();
    const reportedIds = new Set<string>();
    const restoredRunning = new Map<string, RunningBgTask>();
    const argsByCallId = new Map<string, any>();
    const wokenIds = new Set<string>();
    const unreadEnded: Array<{ taskId: string; name: string; status: TerminalTaskStatus; endedAt: number }> = [];
    const endedTaskIds = new Set<string>();
    let lastAssistantIndex = -1;
    for (let i = 0; i < branch.length; i++) {
      const e = branch[i] as any;
      if (e?.type === "message" && e.message?.role === "assistant") lastAssistantIndex = i;
    }

    for (let index = 0; index < branch.length; index++) {
      const entry = branch[index] as any;
      if (!entry) continue;

      if (entry.type === "custom" && entry.customType === TOGGLE_ENTRY_TYPE && isRecord(entry.data)) {
        if (typeof entry.data.enabled === "boolean") nextEnabled = entry.data.enabled;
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
        const task = extractBgRunTask(entry.message.details);
        if (task && task.status === "running" && !task.isAgent) {
          active.set(task.taskId, task);
        }
        const info = extractBgRunInfo(entry.message.details);
        if (info && (info.status === undefined || info.status === "running")) {
          restoredRunning.set(info.taskId, {
            taskId: info.taskId,
            name: info.name || info.taskId,
            takeover: inferRestoredTakeover(info, entry.message.toolCallId, argsByCallId),
            degraded: false,
          });
          activeBgTasks.add(info.taskId);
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
          const record = restoredRunning.get(id);
          const info = readNotificationTaskInfo(isCustomNotification ? entry : entry.message, id, record?.name || id);
          const parsedTs = typeof entry.timestamp === "string" ? Date.parse(entry.timestamp) : NaN;
          const endedAt = Number.isFinite(parsedTs) && parsedTs > 0 ? parsedTs : safeNowMs();
          endedTaskIds.add(id);
          // Batch 8 source 1: terminal notifications after the last assistant message are still unread by the model.
          if (index > lastAssistantIndex) {
            unreadEnded.push({ taskId: id, name: info.name, status: info.status, endedAt });
          }
          active.delete(id);
          restoredRunning.delete(id);
          activeBgTasks.delete(id);
        }
      }

      if (entry.type === "custom_message" && entry.customType === STALL_CUSTOM_TYPE) {
        const id = isRecord(entry.details) ? firstString(entry.details.taskId) : "";
        if (id !== "") reportedIds.add(id);
      }

      // A wake already persisted in the branch is final truth: never send it again after restore/reload.
      if (entry.type === "custom_message" && entry.customType === WAKE_CUSTOM_TYPE) {
        const tasks = isRecord(entry.details) && Array.isArray(entry.details.tasks) ? entry.details.tasks : [];
        for (const task of tasks) {
          const id = isRecord(task) ? firstString(task.id, task.taskId) : "";
          if (id === "") continue;
          wokenIds.add(id);
          active.delete(id);
          restoredRunning.delete(id);
          activeBgTasks.delete(id);
        }
      }
    }

    enabled = nextEnabled;
    resumeAttempts = countResumeAttempts(branch);
    // Batch 8 source 2: restore autoTurns / unresolved alerts / pending[] from this session's state file.
    // wokenIds from persisted xh_bg_wake messages suppress already-delivered events while seeding.
    arbiter.restoreFromState(ctx, branch, wokenIds);
    // Batch 8 source 1 events are enqueued after the state-file pending items so a branch notification (the
    // latest end state) replaces a persisted stall/older status for the same task.
    for (const info of unreadEnded) {
      if (arbiter.hasWoken(info.taskId)) continue;
      arbiter.enqueueTerminal({ taskId: info.taskId, name: info.name, status: info.status, endedAt: info.endedAt });
    }
    // A task whose end is already queued (state-file pending[]) is not running any more, even though its end
    // notification never reached the branch (service restart between end and delivery). Point the wake at its
    // output file instead of the missing notification.
    for (const id of new Set([...restoredRunning.keys(), ...active.keys(), ...activeBgTasks])) {
      if (!arbiter.hasQueuedTerminal(id)) continue;
      const outputPath = active.get(id)?.outputPath ?? "";
      if (outputPath !== "") arbiter.attachTerminalOutput(id, outputPath);
      active.delete(id);
      restoredRunning.delete(id);
      activeBgTasks.delete(id);
    }
    // A restored task whose process is gone (killed together with the services, or ended while nobody was
    // listening) will never send an end notification. Count it as ended and point the wake at its output file.
    // Tasks without a pid, or whose check fails, stay running as before.
    for (const task of [...active.values()]) {
      const id = task.taskId;
      if (typeof task.pid !== "number" || arbiter.hasWoken(id) || arbiter.hasQueuedTerminal(id)) continue;
      let alive = true;
      try {
        alive = isProcessAlive(task.pid);
      } catch {
        alive = true;
      }
      if (alive) continue;
      arbiter.enqueueTerminal({ taskId: id, name: restoredRunning.get(id)?.name || task.name || id, status: "killed", endedAt: safeNowMs() });
      arbiter.attachTerminalOutput(id, task.outputPath);
      active.delete(id);
      restoredRunning.delete(id);
      activeBgTasks.delete(id);
      endedTaskIds.add(id);
    }
    // Restored task_stuck alerts whose task has an end notification in the branch are resolved.
    for (const id of endedTaskIds) {
      try {
        arbiter.resolveTaskStuck(id);
      } catch {
        // Alert maintenance is best effort.
      }
    }
    for (const [id, record] of restoredRunning) {
      if (!arbiter.hasWoken(id)) runningTasks.set(id, record);
    }
    for (const task of active.values()) {
      addWatch(task, ctx, reportedIds.has(task.taskId));
    }
    // Pre-send review (already read / already woken / stale stall / same task latest) and one persist.
    arbiter.finalizeRestore(branch);
    arbiter.onActivityChanged();
    updateStatus(ctx);
    // Batch 8: a non-empty restored queue gets one catch-up check in the next 30 s check period.
    if (arbiter.getQueueLength() > 0) scheduleRestoreCheck();
  }

  function handleAgentSettled(event: { aborted?: boolean } | undefined, ctx: ExtensionContext | undefined): void {
    activeCtx = ctx ?? activeCtx;
    hostRunActive = false;
    cancelRestoreCheck();
    reloadConfig(false);
    cancelResumeTimer();
    arbiter.setResumePending(false);
    const branch = branchOf(ctx);
    arbiter.onSettled(event, ctx, branch);
    if (shuttingDown) return;
    if (event?.aborted === true) {
      // User abort: keep queued events, never auto-send until the next user message.
      arbiter.pump(ctx, branch);
      return;
    }
    resumeAttempts = countResumeAttempts(branch);
    let scheduledResume = false;
    if (enabled) {
      const last = findLastAssistant(branch);
      if (last && last.message?.stopReason === "error") {
        const errorMessage = assistantErrorText(last.message);
        if (isNetworkModelErrorText(errorMessage) && resumeAttempts < resumeMax) {
          const attempt = resumeAttempts + 1;
          const delayMs = RESUME_DELAYS_MS[attempt - 1] ?? RESUME_DELAYS_MS[RESUME_DELAYS_MS.length - 1];
          const erroredAt = errorTimestamp(last.entry, last.message, now());
          const max = resumeMax;
          resumeTimer = scheduleTimeout(() => {
            resumeTimer = null;
            if (shuttingDown || !enabled) return;
            resumeAttempts = Math.max(resumeAttempts, attempt);
            arbiter.setResumePending(false);
            arbiter.enqueueResume({
              customType: RESUME_CUSTOM_TYPE,
              attempt,
              max,
              delayMs,
              erroredAt,
              errorMessage,
              content: "网络中断后自动续跑（第 " + attempt + "/" + max + " 次）。请从中断处继续，不要重复已完成的步骤。",
              details: { attempt, max, delayMs, erroredAt, errorMessage },
            });
            arbiter.pump(activeCtx, branchOf(activeCtx));
          }, delayMs);
          unrefTimer(resumeTimer);
          scheduledResume = true;
        }
      }
    }
    if (scheduledResume) {
      // While a resume is pending, other automatic events wait so the resume can absorb them into one message.
      arbiter.setResumePending(true);
    }
    arbiter.pump(ctx, branch);
  }

  // --- Lifecycle / user input -------------------------------------------------

  pi.on("session_start", async (_event, ctx) => restore(ctx));
  pi.on("session_tree", async (_event, ctx) => restore(ctx));

  pi.on("session_shutdown", async () => {
    shuttingDown = true;
    hostRunActive = false;
    cancelResumeTimer();
    stopWatchdogTimer();
    cancelCoalesceTimer();
    cancelRestoreCheck();
    coalesceFirstEndAt = null;
    for (const watch of watches.values()) cancelProbe(watch);
    watches.clear();
    pendingTakeovers.clear();
    runningTasks.clear();
    earlyTerminals.clear();
    activeBgTasks.clear();
    arbiter.shutdown();
  });

  // A user prompt while waiting cancels the pending auto-resume timer, resets the auto-turn counter,
  // resolves the budget alert, and (when events are queued) attaches them as a summary to this turn's context.
  pi.on("input", async (_event, ctx) => {
    activeCtx = ctx ?? activeCtx;
    cancelResumeTimer();
    cancelRestoreCheck();
    arbiter.setContext(ctx);
    arbiter.setResumePending(false);
    arbiter.onUserMessage(ctx);
  });

  pi.on("before_agent_start", async (event, ctx) => {
    activeCtx = ctx ?? activeCtx;
    hostRunActive = true;
    reloadConfig(false);
    arbiter.beforeAgentStart((event as any)?.messageType, ctx, branchOf(ctx));
    if (arbiter.getQueueLength() === 0) cancelRestoreCheck();
  });

  // Request-time only: append [XH_PENDING_EVENTS] to the messages sent to the model for this call.
  // The returned messages are not persisted to the session and never shown in the UI.
  pi.on("context", async (event, ctx) => {
    activeCtx = ctx ?? activeCtx;
    const messages = Array.isArray((event as any)?.messages) ? (event as any).messages : [];
    const result = arbiter.onContext(messages);
    if (result !== undefined) return result as any;
    return undefined;
  });

  // Any new agent run (user prompt, background-task wakeup, etc.) supersedes a pending resume.
  pi.on("agent_start", async (_event, ctx) => {
    activeCtx = ctx ?? activeCtx;
    hostRunActive = true;
    cancelResumeTimer();
    arbiter.setContext(ctx);
    arbiter.setResumePending(false);
  });

  pi.on("agent_settled", async (event, ctx) => {
    handleAgentSettled(event as any, ctx);
  });

  // message_end fires for agent-loop messages; custom messages sent while idle with triggerTurn:false only use
  // the public session emit path, so terminal events (not message_end) are the primary end signal for takeover.
  pi.on("message_end", async (event, ctx) => {
    activeCtx = ctx ?? activeCtx;
    const message = (event as any)?.message;
    if (!message) return;
    if (message.role === "assistant") {
      if (isSuccessfulAssistant(message)) {
        resumeAttempts = 0;
        if (resumeTimer !== null) {
          cancelResumeTimer();
          arbiter.setResumePending(false);
        }
      }
      return;
    }
    if (message.role === "custom" && message.customType === NOTIFICATION_CUSTOM_TYPE) {
      const id = extractNotificationTaskId(message.details, message.content);
      handleNotificationForBackgroundTask(id, message);
    }
  });

  // Take over completion wake for bg_run: mutate event.input in place before the tool executes.
  // Pi's tool_call contract allows in-place mutation of event.input and does not re-validate afterwards.
  // Fusion workflows are separate tools (registered in pi-background-tasks src/fusion-extension.ts); bg_run's
  // own parameter schema has no fusion/mode field, so filtering on toolName === "bg_run" excludes fusion tasks.
  pi.on("tool_call", async (event, ctx) => {
    activeCtx = ctx ?? activeCtx;
    try {
      if (!coalesceEnabled) return;
      const e = event as any;
      if (e?.toolName !== "bg_run") return;
      const input = e?.input;
      if (!isRecord(input)) return;
      if (input.triggerOnCompletion === false) return; // model explicitly opted out: do not take over
      const toolCallId = firstString(e.toolCallId);
      // Without a toolCallId the later tool_result cannot be paired with this takeover, so the task would never be
      // woken. Leave Pi's native completion trigger in place instead.
      if (toolCallId === "") return;
      pendingTakeovers.set(toolCallId, { fallback: false });
      try {
        input.triggerOnCompletion = false;
        if (input.triggerOnCompletion !== false) throw new Error("triggerOnCompletion mutation did not stick");
      } catch {
        // Native trigger stays enabled; still arrange an immediate wake at completion (extra wake is acceptable).
        if (toolCallId !== "") pendingTakeovers.set(toolCallId, { fallback: true });
        return;
      }
    } catch {
      try {
        const e = event as any;
        if (e?.toolName === "bg_run") {
          const toolCallId = firstString(e.toolCallId);
          if (toolCallId !== "") pendingTakeovers.set(toolCallId, { fallback: true });
        }
      } catch {
        // Never throw from tool_call: a throwing handler would block tool execution in Pi.
      }
    }
  });

  // bg_run tool results carry { task: { id, name, outputPath, status, isAgent, pid, ... } } in details.
  pi.on("tool_result", async (event, ctx) => {
    activeCtx = ctx ?? activeCtx;
    const result = event as any;
    if (result?.toolName !== "bg_run") return;
    if (result?.isError) {
      try {
        const callId = firstString(result.toolCallId);
        if (callId !== "") pendingTakeovers.delete(callId);
      } catch {
        // Ignore pending cleanup errors.
      }
      return;
    }
    let cleanTakeover = false;
    try {
      cleanTakeover = trackBgRunResult(result);
    } catch {
      // If wake bookkeeping failed for a taken-over call, keep a degraded record so its terminal event still
      // produces an immediate wake instead of being lost.
      try {
        const callId = firstString(result?.toolCallId);
        const pending = callId !== "" ? pendingTakeovers.get(callId) : undefined;
        if (callId !== "") pendingTakeovers.delete(callId);
        if (pending) {
          const info = extractBgRunInfo(result?.details);
          if (info && (info.status === undefined || info.status === "running")) {
            runningTasks.set(info.taskId, {
              taskId: info.taskId,
              name: info.name || info.taskId,
              takeover: true,
              degraded: true,
            });
          }
        }
      } catch {
        // Never throw from tool_result.
      }
    }
    let rewrittenContent: any[] | undefined;
    if (cleanTakeover) {
      // The executed bg_run saw triggerOnCompletion:false, so its receipt says notification-only. For a clean
      // takeover, show the model the notification-and-wake wording instead; return { content } only if both
      // lines were found (Pi replaces the tool result content with it, details stay untouched).
      try {
        rewrittenContent = rewriteBgRunCompletionGuidance(result.content);
      } catch {
        rewrittenContent = undefined;
      }
    }
    try {
      const info = extractBgRunInfo(result.details);
      const task = extractBgRunTask(result.details);
      if (info) {
        const running = info.status === undefined || info.status === "running";
        const before = activeBgTasks.has(info.taskId);
        if (running) activeBgTasks.add(info.taskId);
        else activeBgTasks.delete(info.taskId);
        if (before !== activeBgTasks.has(info.taskId) || running) arbiter.onActivityChanged();
      }
      if (task && task.status === "running" && !task.isAgent) addWatch(task, ctx);
    } catch {
      // Never throw from tool_result.
    }
    if (rewrittenContent !== undefined) return { content: rewrittenContent };
    return;
  });

  // pi-background-tasks emits this on its shared event bus for every terminal transition.
  try {
    (pi as any).events?.on?.(TERMINAL_CHANNEL, (payload: unknown) => {
      try {
        handleTerminalEvent(payload);
      } catch {
        // Never let an exception escape the shared event bus.
      }
    });
  } catch {
    // Older hosts without pi.events still rely on the notification message_end path.
  }

  // --- xh_bg_expect_quiet tool (Batch 7 section 8.2 layer 1) -------------------

  const expectQuietTool = {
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
        return { content: [{ type: "text", text: "错误：taskId 必须是非空的任务 id 字符串。" }], details: { ok: false } };
      }
      const minutes = params?.minutes;
      if (typeof minutes !== "number" || !Number.isFinite(minutes) || minutes < 1 || minutes > 1440) {
        return { content: [{ type: "text", text: "错误：minutes 必须是 1–1440 之间的数字。" }], details: { ok: false } };
      }
      const watch = watches.get(taskId);
      if (!watch) {
        return {
          content: [{ type: "text", text: "错误：任务 " + taskId + " 不存在或已结束，无法声明静默时长。" }],
          details: { ok: false },
        };
      }
      watch.declaredMinutes = minutes;
      return {
        content: [{ type: "text", text: "已声明：任务 " + watch.name + "（" + taskId + "）预计最长 " + minutes + " 分钟无输出仍属正常。" }],
        details: { ok: true, taskId, minutes },
      };
    },
  };
  try {
    const register = (pi as any).registerTool;
    if (typeof register === "function") register.call(pi, expectQuietTool);
  } catch {
    // Tool registration failure must not break the extension.
  }

  // --- /xh-resume command (zero token) ----------------------------------------

  pi.registerCommand("xh-resume", {
    description: "自动续跑开关与状态：/xh-resume [on|off|cancel|status]（cancel 只取消这一次等待）",
    handler: async (args, ctx) => {
      const arg = (args ?? "").trim().toLowerCase();
      if (arg === "" || arg === "status") {
        updateStatus(ctx);
        notify(
          ctx,
          "自动续跑: " + (enabled ? "开启" : "关闭") + "（本次网络中断已续跑 " + resumeAttempts + "/" + resumeMax + " 次；卡住检测正在监视 " + watches.size + " 个任务）",
        );
        return;
      }
      if (arg === "on" || arg === "enable" || arg === "true" || arg === "1") {
        enabled = true;
        pi.appendEntry(TOGGLE_ENTRY_TYPE, { enabled: true, updatedAt: new Date().toISOString() });
        updateStatus(ctx);
        notify(ctx, "自动续跑: 已开启");
        return;
      }
      if (arg === "cancel" || arg === "skip") {
        // Drop only the pending wait; the toggle stays as it is for later network failures.
        const hadPending = resumeTimer !== null || arbiter.getQueueLength() > 0;
        cancelResumeTimer();
        arbiter.setResumePending(false);
        pumpArbiter();
        updateStatus(ctx);
        notify(ctx, hadPending ? "自动续跑: 已取消本次等待（开关仍开启）" : "自动续跑: 当前没有等待中的续跑");
        return;
      }
      if (arg === "off" || arg === "disable" || arg === "false" || arg === "0") {
        enabled = false;
        cancelResumeTimer();
        arbiter.setResumePending(false);
        pi.appendEntry(TOGGLE_ENTRY_TYPE, { enabled: false, updatedAt: new Date().toISOString() });
        updateStatus(ctx);
        notify(ctx, "自动续跑: 已关闭");
        return;
      }
      notify(ctx, "不支持的参数「" + arg + "」，可选：/xh-resume on | off | cancel | status", "warning");
    },
  });
}

export default function xhResilience(pi: ExtensionAPI): void {
  createXhResilience(pi);
}
