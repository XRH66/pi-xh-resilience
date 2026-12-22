// starter-slice1/extensions/xh-resilience/hostRuntime.ts
// What the parts of this extension share: clock, timers, file and process probes, current settings, and the state
// of the session they run in. Everything that touches the outside goes through here, so tests can replace it.

import type { FileStat } from "./arbiterEvents.ts";
import { unrefTimer } from "./arbiter.ts";
import type { ProcessQuery } from "./processTree.ts";
import type { ResilienceValues } from "./xhConfig.ts";

export type TimerHandle = any;

export interface HostRuntime {
  nowMs(): number;
  setTimeout(fn: () => void, ms: number): TimerHandle;
  clearTimeout(handle: TimerHandle): void;
  setInterval(fn: () => void, ms: number): TimerHandle;
  clearInterval(handle: TimerHandle): void;
  statFile(filePath: string): FileStat | null;
  queryProcessTree: ProcessQuery;
  isProcessAlive(pid: number): boolean;
  settings(): Readonly<ResilienceValues>;
  /** The session is shutting down: start nothing new. */
  isClosing(): boolean;
  /** The model is running. */
  isBusy(): boolean;
  context(): any;
  branch(): any[];
}

export interface TimerSlot {
  /** Replace whatever is waiting. Returns false when the timer could not be started. */
  start(fn: () => void, ms: number): boolean;
  cancel(): void;
  isWaiting(): boolean;
}

/** A place for at most one waiting timer. It never keeps the process alive. */
export function createTimerSlot(runtime: HostRuntime): TimerSlot {
  let handle: TimerHandle = null;
  const cancel = (): void => {
    if (handle === null) return;
    try {
      runtime.clearTimeout(handle);
    } catch {
      // Ignore injected timer handles that fail to clear.
    }
    handle = null;
  };
  return {
    start(fn, ms) {
      cancel();
      try {
        handle = runtime.setTimeout(() => {
          handle = null;
          fn();
        }, ms);
        unrefTimer(handle);
        return true;
      } catch {
        handle = null;
        return false;
      }
    },
    cancel,
    isWaiting: () => handle !== null,
  };
}
