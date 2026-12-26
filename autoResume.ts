// starter-slice1/extensions/xh-resilience/autoResume.ts
// Automatic resume after a model error that passes: network, rate limit, overload (modelErrors.ts). Runs once Pi has
// fully settled (agent_settled, never agent_end), waits as long as the provider asked or 30 / 60 / 120 s, and keeps
// the wait in the arbiter state file so a reload or restart does not lose it. When waiting does not help (quota used
// up, attempts used up) it goes on with the user's backup model, or stops.

import type { Arbiter } from "./arbiter.ts";
import { RESUME_CUSTOM_TYPE, type ResumeWait } from "./arbiterEvents.ts";
import { createTimerSlot, type HostRuntime } from "./hostRuntime.ts";
import { classifyModelError, resumeDelayMs, type ModelErrorKind } from "./modelErrors.ts";
import { assistantErrorText, countResumeAttempts, errorTimestamp, findLastAssistant, messageModel } from "./resumeRules.ts";

const REASONS: Readonly<Record<ModelErrorKind, string>> = {
  network: "网络中断",
  rate_limit: "模型限流",
  overloaded: "模型繁忙",
  quota: "额度用完",
  other: "模型出错",
};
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
  onSettled(branch: any[], aborted: boolean): Promise<void>;
  onRestored(branch: any[], enabled: boolean): void;
  /** Pick up the resume left over from before a reload / restart. */
  restoreWait(wait: ResumeWait, branch: any[]): void;
}

export interface AutoResumeOptions {
  /** Leaves the model that failed; returns the one to go on with, or "" when there is none. */
  switchModel(failed: string): Promise<string>;
  notify(message: string): void;
}

export function createAutoResume(runtime: HostRuntime, arbiter: Arbiter, options: AutoResumeOptions): AutoResume {
  const timer = createTimerSlot(runtime);
  let enabled = true;
  let attempts = 0;
  /** Goes up when a new run, a user message or a cancel makes an unfinished model switch pointless. */
  let round = 0;

  /** `switchedTo` is set when the resume runs on another model than the one that failed. */
  function schedule(wait: ResumeWait, errorMessage: string, switchedTo = ""): void {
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
        content:
          (switchedTo === ""
            ? `${REASONS[classifyModelError(errorMessage, erroredAt).kind]}后自动续跑（第 ${attempt}/${max} 次）。`
            : `原来的模型暂时不能用，已换用 ${switchedTo} 自动续跑。`) + "请从中断处继续，不要重复已完成的步骤。",
        details: { attempt, max, delayMs, erroredAt, errorMessage, ...(switchedTo === "" ? {} : { switchedTo }) },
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
    cancelTimer() {
      round += 1;
      timer.cancel();
    },
    cancelWait() {
      round += 1;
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
    async onSettled(branch, aborted) {
      const mine = ++round;
      timer.cancel();
      arbiter.setResumePending(false);
      // A user abort schedules nothing: queued events wait until the next user message.
      if (aborted) return;
      attempts = countResumeAttempts(branch);
      const max = runtime.settings().resumeAttempts;
      const last = enabled && max > 0 && !runtime.isClosing() ? findLastAssistant(branch) : null;
      if (last?.message?.stopReason !== "error") return;
      const errorMessage = assistantErrorText(last.message);
      const erroredAt = errorTimestamp(last.entry, last.message, runtime.nowMs());
      const { kind } = classifyModelError(errorMessage, erroredAt);
      if (kind === "other") return;
      const attempt = attempts + 1;
      const delayMs = resumeDelayMs(errorMessage, attempt, erroredAt);
      if (attempt <= max && delayMs !== null) {
        schedule({ attempt, max, delayMs, erroredAt, dueAt: runtime.nowMs() + delayMs }, errorMessage);
        return;
      }
      const switchedTo = await options.switchModel(messageModel(last.message));
      if (mine !== round || runtime.isClosing()) return;
      if (switchedTo !== "") {
        options.notify(`${REASONS[kind]}，已换用 ${switchedTo} 继续。`);
        schedule({ attempt: Math.min(attempt, max), max, delayMs: 0, erroredAt, dueAt: runtime.nowMs() }, errorMessage, switchedTo);
      } else if (attempt > max) {
        const advice = kind === "network" ? "请检查网络后点“继续”。" : "请过一会儿点“继续”。";
        arbiter.addResumeStoppedAlert(`${REASONS[kind]}，自动续跑 ${attempts} 次仍失败，已停下。${advice}`);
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
