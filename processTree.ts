// starter-slice1/extensions/xh-resilience/processTree.ts
// Process checks for the stall watchdog and for tasks restored after a restart. The tree is sampled from Windows
// Win32_Process through PowerShell; tests always inject their own sampler and never launch PowerShell.

import { execFile } from "node:child_process";
import { isPlainRecord as isRecord } from "./extensionSettings.ts";

export const PROCESS_QUERY_TIMEOUT_MS = 5_000;

export interface ProcessSample {
  /** Total CPU seconds (kernel + user) of the task process and all its descendants. */
  cpuSeconds: number;
  readBytes: number;
  writeBytes: number;
}

export type ProcessQuery = (rootPid: number) => ProcessSample | null | undefined | Promise<ProcessSample | null | undefined>;

/** True when a process with this pid exists (EPERM means it exists but belongs to someone else). */
export function defaultIsProcessAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error: any) {
    return error?.code === "EPERM";
  }
}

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

export function normalizeSample(value: unknown): ProcessSample | null {
  if (!isRecord(value)) return null;
  const cpuSeconds = Number(value.cpuSeconds);
  const readBytes = Number(value.readBytes);
  const writeBytes = Number(value.writeBytes);
  if (!Number.isFinite(cpuSeconds) || !Number.isFinite(readBytes) || !Number.isFinite(writeBytes)) return null;
  return { cpuSeconds, readBytes, writeBytes };
}
