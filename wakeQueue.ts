// starter-slice1/extensions/xh-resilience/wakeQueue.ts
// When to hand the arbiter's queued events to the model: right away, after a short window so tasks that finish
// together wake it once, or in a catch-up check after a restore.

import type { Arbiter } from "./arbiter.ts";
import { createTimerSlot, type HostRuntime } from "./hostRuntime.ts";

const MAX_COALESCE_MS = 15_000;
const RESTORE_CHECK_MS = 30_000;

export interface WakeQueue {
  /** Send what is due now. Returns true when a message went out. */
  pump(): boolean;
  /** Send after the merge window; further calls extend it, up to 15 s after the first task ended. */
  pumpMerged(): void;
  /** A task ended at this time: the merge window counts from the first one. */
  noteTaskEnded(at: number): void;
  cancelMerge(): void;
  /** Catch-up check within 30 s of a restore, repeated while the model is busy. */
  scheduleRestoreCheck(): void;
  cancelRestoreCheck(): void;
}

export function createWakeQueue(runtime: HostRuntime, arbiter: Arbiter): WakeQueue {
  const mergeTimer = createTimerSlot(runtime);
  const restoreTimer = createTimerSlot(runtime);
  let firstEndAt: number | null = null;

  function cancelMerge(): void {
    mergeTimer.cancel();
    firstEndAt = null;
  }

  function pump(): boolean {
    const sent = arbiter.pump(runtime.context(), runtime.branch());
    if (arbiter.getQueueLength() === 0) {
      cancelMerge();
      restoreTimer.cancel();
    }
    return sent;
  }

  /** For timer callbacks, which must never throw. */
  function pumpQuietly(): void {
    try {
      pump();
    } catch {
      // The events stay queued for the next chance.
    }
  }

  function pumpMerged(): void {
    if (runtime.isClosing() || arbiter.getQueueLength() === 0) return;
    const current = runtime.nowMs();
    firstEndAt = firstEndAt ?? current;
    const target = Math.min(current + runtime.settings().coalesceSeconds * 1000, firstEndAt + MAX_COALESCE_MS);
    const started =
      target > current &&
      mergeTimer.start(() => {
        firstEndAt = null;
        pumpQuietly();
      }, target - current);
    if (started) return;
    // Window already over, or no timer available: wake now rather than wait forever.
    cancelMerge();
    pump();
  }

  // Paused reasons (ask / budget / gate) wait for their own events instead of polling here.
  function scheduleRestoreCheck(): void {
    restoreTimer.cancel();
    if (runtime.isClosing() || arbiter.getQueueLength() === 0) return;
    const started = restoreTimer.start(() => {
      if (runtime.isClosing()) return;
      pumpQuietly();
      if (arbiter.getQueueLength() > 0 && arbiter.getPaused() === null && runtime.isBusy()) scheduleRestoreCheck();
    }, RESTORE_CHECK_MS);
    if (!started) pump();
  }

  return {
    pump,
    pumpMerged,
    noteTaskEnded(at) {
      firstEndAt = firstEndAt ?? at;
    },
    cancelMerge,
    scheduleRestoreCheck,
    cancelRestoreCheck: restoreTimer.cancel,
  };
}
