// starter-slice1/extensions/xh-resilience/resumeRules.ts
// Rules for the automatic resume, as pure functions: which model errors count as network errors, how many
// resumes a branch already used, and what the last assistant message says.

import { RESUME_CUSTOM_TYPE } from "./arbiterEvents.ts";

// Written before a user message that another extension sent, so that message does not reset the resume count.
export const INJECTED_INPUT_ENTRY_TYPE = "xh_resume_injected_input";

// Kept in sync with web-ui/src/harness/displayParsers.ts (no cross-directory import).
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
