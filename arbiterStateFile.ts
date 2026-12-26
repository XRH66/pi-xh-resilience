// starter-slice1/extensions/xh-resilience/arbiterStateFile.ts
// Format of <piAgentRoot>/xh-arbiter/<sessionId>.json, reading back its queued events, and removing old files.
// The desktop UI reads these files too (tools/gateway), so fields are only ever added.

import * as fs from "node:fs";
import * as path from "node:path";
import {
  firstString,
  normalizeTerminalStatus,
  RESUME_CUSTOM_TYPE,
  type QueuedEvent,
  type ResumeWait,
} from "./arbiterEvents.ts";
import { isPlainRecord as isRecord } from "./extensionSettings.ts";

export const SESSION_ID_PATTERN = /^[A-Za-z0-9_-]{1,128}$/;
export const ARBITER_STATE_DIR = "xh-arbiter";
export const OLD_STATE_FILE_MS = 30 * 24 * 60 * 60 * 1000;
export type PausedReason = null | "ask" | "budget" | "gate";
export type AlertKind = "budget_paused" | "task_stuck" | "resume_stopped";
export interface ArbiterAlert {
  id: string;
  kind: AlertKind;
  taskId: string | null;
  taskName: string | null;
  text: string;
  createdAt: number;
  resolved: boolean;
}

/** One queued wake event persisted in the state file. */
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
  /** Automatic turns in a row without progress. */
  autoTurns: number;
  /** All automatic turns since the last user message. */
  autoTurnsTotal: number;
  maxAutoTurns: number;
  runningBgTasks: number;
  finalSettled: boolean;
  lastSettledAt: number;
  alerts: ArbiterAlert[];
  pending: PersistedPendingItem[];
  /** Present only while an automatic resume is waiting for its delay. */
  resumeWait?: ResumeWait;
  /** Process that wrote the file; cleanup keeps files of live processes. */
  ownerPid: number;
  updatedAt: number;
}

export function isValidSessionId(value: unknown): value is string {
  if (typeof value !== "string") return false;
  if (value === "" || value.includes("..") || value.includes("/") || value.includes("\\")) return false;
  return SESSION_ID_PATTERN.test(value);
}

/**
 * Delete state files in <piAgentRoot>/xh-arbiter not updated for 30 days. Missing dir is fine.
 * Files of the current session and of processes that are still running are kept.
 */
export function cleanupOldArbiterFiles(
  piAgentRoot: string,
  nowMs: number,
  log?: (message: string) => void,
  currentSessionId?: string,
  isProcessAlive?: (pid: number) => boolean,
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
    if (!name.endsWith(".json") || name === currentSessionId + ".json") continue;
    const full = path.join(dir, name);
    try {
      const stat = fs.statSync(full);
      // Prefer the state file's own updatedAt when present: it is written by the extension clock, while
      // mtime is the filesystem clock (they can differ under an injected test clock). Fall back to mtime.
      let updatedAt = stat.mtimeMs;
      let ownerPid: unknown;
      try {
        const parsed = JSON.parse(fs.readFileSync(full, "utf8"));
        if (isRecord(parsed)) ownerPid = parsed.ownerPid;
        if (isRecord(parsed) && typeof parsed.updatedAt === "number" && Number.isFinite(parsed.updatedAt) && parsed.updatedAt > 0) {
          updatedAt = parsed.updatedAt;
        }
      } catch {
        // Unreadable/invalid old file: judge by mtime.
      }
      if (nowMs - updatedAt > OLD_STATE_FILE_MS) {
        if (typeof ownerPid === "number" && isProcessAlive?.(ownerPid) === true) continue;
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
