// Did an automatic turn achieve anything? Read from the session: the job that woke it succeeded, a file was changed, or
// a task was closed on the board (pi-orchestrator). Turns with progress do not count towards the limit of automatic turns.

import { RESUME_CUSTOM_TYPE, WAKE_CUSTOM_TYPE } from "./arbiterEvents.ts";
import { isPlainRecord as isRecord } from "./extensionSettings.ts";

const CHANGE_TOOLS: ReadonlySet<string> = new Set(["edit", "write"]);
const OPEN_STATUSES: ReadonlySet<unknown> = new Set(["pending", "in_progress"]);

/** The automatic message in this entry, or null. */
function wakeMessage(entry: any): any {
  const message = entry?.type === "custom_message" ? entry : entry?.type === "message" && entry.message?.role === "custom" ? entry.message : null;
  return message?.customType === WAKE_CUSTOM_TYPE || message?.customType === RESUME_CUSTOM_TYPE ? message : null;
}

function closedTasks(entry: any): number | null {
  if (entry?.type !== "custom" || entry.customType !== "orch_task_state" || !Array.isArray(entry.data?.tasks)) return null;
  return entry.data.tasks.filter((task: unknown) => isRecord(task) && !OPEN_STATUSES.has(task.status)).length;
}

/** Looks at everything since the last automatic message; false when there is none. */
export function madeProgressSinceWake(branch: readonly unknown[]): boolean {
  let start = branch.length - 1;
  while (start >= 0 && wakeMessage(branch[start]) === null) start -= 1;
  if (start < 0) return false;
  const jobs = wakeMessage(branch[start]).details?.tasks;
  if (Array.isArray(jobs) && jobs.some((job) => job?.status === "completed")) return true;

  let closedBefore = 0;
  for (let i = start - 1; i >= 0; i -= 1) {
    const closed = closedTasks(branch[i]);
    if (closed === null) continue;
    closedBefore = closed;
    break;
  }
  return branch.slice(start + 1).some((item) => {
    const entry = item as any;
    const message = entry?.type === "message" ? entry.message : undefined;
    if (message?.role === "toolResult" && message.isError !== true && CHANGE_TOOLS.has(message.toolName)) return true;
    return (closedTasks(entry) ?? 0) > closedBefore;
  });
}
