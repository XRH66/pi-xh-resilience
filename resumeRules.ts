// starter-slice1/extensions/xh-resilience/resumeRules.ts
// Rules for the automatic resume, as pure functions: how many resumes a branch already used, and what the last
// assistant message says. Which errors are worth a resume is in modelErrors.ts.

import { RESUME_CUSTOM_TYPE } from "./arbiterEvents.ts";

// Written before a user message that another extension sent, so that message does not reset the resume count.
export const INJECTED_INPUT_ENTRY_TYPE = "xh_resume_injected_input";

export function isSuccessfulAssistant(message: any): boolean {
  if (!message || message.role !== "assistant") return false;
  const stopReason = message.stopReason;
  if (typeof stopReason !== "string" || stopReason === "") return false;
  return stopReason !== "error" && stopReason !== "aborted" && stopReason !== "pending" && stopReason !== "deferred";
}

/** Automatic resumes since the last successful reply or the last message the user sent. */
export function countResumeAttempts(branch: unknown[]): number {
  let count = 0;
  let injected = 0;
  for (const item of branch) {
    const entry = item as any;
    if (!entry) continue;
    if (entry.type === "custom" && entry.customType === INJECTED_INPUT_ENTRY_TYPE) injected += 1;
    if (entry.type === "message") {
      const message = entry.message;
      if (message?.role === "user") {
        if (injected > 0) injected -= 1;
        else count = 0;
      } else if (isSuccessfulAssistant(message)) count = 0;
    }
    if (entry.type === "custom_message" && entry.customType === RESUME_CUSTOM_TYPE) count += 1;
  }
  return count;
}

export function findLastAssistant(branch: unknown[]): { entry: any; message: any } | null {
  for (let i = branch.length - 1; i >= 0; i--) {
    const entry = branch[i] as any;
    if (entry?.type === "message" && entry.message?.role === "assistant") {
      return { entry, message: entry.message };
    }
  }
  return null;
}

export function assistantErrorText(message: any): string {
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

export function errorTimestamp(entry: any, message: any, fallback: number): number {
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

/** "provider/model" of the model that wrote this message, or "" when it does not say. */
export function messageModel(message: any): string {
  return typeof message?.provider === "string" && typeof message.model === "string" ? `${message.provider}/${message.model}` : "";
}
