// starter-slice1/extensions/xh-resilience/autoResume.ts
// Automatic resume after a network-class model error. Runs once Pi has fully settled (agent_settled, never
// agent_end), waits 30 / 60 / 120 s for attempts 1 / 2 / 3, and keeps the wait in the arbiter state file so a
// reload or restart does not lose it.

import type { Arbiter } from "./arbiter.ts";
import { RESUME_CUSTOM_TYPE, type ResumeWait } from "./arbiterEvents.ts";
import { createTimerSlot, type HostRuntime } from "./hostRuntime.ts";
import { assistantErrorText, countResumeAttempts, errorTimestamp, findLastAssistant, isNetworkModelErrorText } from "./resumeRules.ts";

const RESUME_DELAYS_MS = [30_000, 60_000, 120_000];
// A restored resume that was due longer ago than this is not sent on its own any more.
const RESUME_STALE_MS = 10 * 60_000;

export interface AutoResume {
  isEnabled(): boolean;
  setEnabled(value: boolean): void;
  /** Resumes used since the last successful reply or the last message the user sent. */
  attempts(): number;
  isWaiting(): boolean;
  cancelTimer(): void;
  /** Stop waiting and let the other queued events go. */
  cancelWait(): void;
  resetAttempts(): void;
  /** The model answered: the network is back. */
  onSuccess(): void;
  onSettled(branch: any[], aborted: boolean): void;
  onRestored(branch: any[], enabled: boolean): void;
  /** Pick up the resume left over from before a reload / restart. */
  restoreWait(wait: ResumeWait, branch: any[]): void;
}

export function createAutoResume(runtime: HostRuntime, arbiter: Arbiter): AutoResume {
  const timer = createTimerSlot(runtime);
  let enabled = true;
  let attempts = 0;

  function schedule(wait: ResumeWait, errorMessage: string): void {
    const { attempt, max, delayMs, erroredAt } = wait;
    const started = timer.start(() => {
      if (runtime.isClosing() || !enabled) return;
      attempts = Math.max(attempts, attempt);
      // Queue before clearing the wait, so the state file never shows neither.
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
      arbiter.setResumePending(false);
      arbiter.pump(runtime.context(), runtime.branch());
    }, Math.max(0, wait.dueAt - runtime.nowMs()));
    // While a resume is pending, other automatic events wait so the resume can absorb them into one message.
    if (started) arbiter.setResumePending(true, wait);
  }

  return {
    isEnabled: () => enabled,
    setEnabled(value) {
      enabled = value;
    },
    attempts: () => attempts,
    isWaiting: timer.isWaiting,
    cancelTimer: timer.cancel,
    cancelWait() {
      timer.cancel();
      arbiter.setResumePending(false);
    },
    resetAttempts() {
      attempts = 0;
    },
    onSuccess() {
      attempts = 0;
      arbiter.resolveResumeStopped();
      if (!timer.isWaiting()) return;
      timer.cancel();
      arbiter.setResumePending(false);
    },
    onSettled(branch, aborted) {
      timer.cancel();
      arbiter.setResumePending(false);
      // A user abort schedules nothing: queued events wait until the next user message.
      if (aborted) return;
      attempts = countResumeAttempts(branch);
      const last = enabled && !runtime.isClosing() ? findLastAssistant(branch) : null;
      if (last?.message?.stopReason !== "error") return;
      const errorMessage = assistantErrorText(last.message);
      if (!isNetworkModelErrorText(errorMessage)) return;
      const max = runtime.settings().resumeAttempts;
      if (attempts < max) {
        const attempt = attempts + 1;
        const delayMs = RESUME_DELAYS_MS[attempt - 1] ?? RESUME_DELAYS_MS[RESUME_DELAYS_MS.length - 1];
        const erroredAt = errorTimestamp(last.entry, last.message, runtime.nowMs());
        schedule({ attempt, max, delayMs, erroredAt, dueAt: runtime.nowMs() + delayMs }, errorMessage);
      } else if (max > 0) {
        arbiter.addResumeStoppedAlert("网络中断，自动续跑 " + attempts + " 次仍失败，已停下。请检查网络后点“继续”。");
      }
    },
    onRestored(branch, nextEnabled) {
      enabled = nextEnabled;
      attempts = countResumeAttempts(branch);
    },
    // Only sent when the branch still ends in that same error, so it can neither fire twice nor override anything
    // said since.
    restoreWait(wait, branch) {
      if (!enabled) return;
      let index = branch.length - 1;
      while (index >= 0) {
        const entry = branch[index];
        if (entry?.type === "message" && (entry.message?.role === "assistant" || entry.message?.role === "user")) break;
        if (entry?.type === "custom_message" && entry.customType === RESUME_CUSTOM_TYPE) return;
        index -= 1;
      }
      const entry = branch[index];
      const message = entry?.message;
      if (message?.role !== "assistant" || message.stopReason !== "error") return;
      if (errorTimestamp(entry, message, NaN) !== wait.erroredAt) return;
      if (runtime.nowMs() - wait.dueAt >= RESUME_STALE_MS) {
        arbiter.addResumeStoppedAlert("重启前等着的自动续跑已过期，没有发送。请点“继续”。");
        return;
      }
      schedule(wait, assistantErrorText(message));
    },
  };
}
