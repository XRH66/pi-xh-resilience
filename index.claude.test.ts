// 主控（Claude）第三批反向验收：执行方没见过的合并唤醒场景。
// Run: node --test starter-slice1/extensions/xh-resilience/index.claude.test.ts
import test from "node:test";
import assert from "node:assert/strict";
import * as path from "node:path";
import xhResilience, { createXhResilience } from "./index.ts";
import { countResumeAttempts, isNetworkModelErrorText, modelErrorHttpStatus } from "./resumeRules.ts";
import { resolveCoalesceEnabled } from "./backgroundTasks.ts";

// ---------------------------------------------------------------------------
// Fakes: clock/timers, Pi API, session branch helpers
// ---------------------------------------------------------------------------

function createFakeClock(start = 1_800_000_000_000) {
  const state = { nowMs: start };
  const timeouts = new Map<number, { at: number; fn: () => void }>();
  const intervals = new Map<number, { every: number; next: number; fn: () => void }>();
  let nextId = 1;
  let unrefCount = 0;
  const makeHandle = (id: number) => ({
    id,
    unref() {
      unrefCount += 1;
      return this;
    },
  });
  const clock = {
    now: () => state.nowMs,
    get nowMs() {
      return state.nowMs;
    },
    get unrefCount() {
      return unrefCount;
    },
    get timeoutCount() {
      return timeouts.size;
    },
    get intervalCount() {
      return intervals.size;
    },
    setTimeout(fn: () => void, ms: number) {
      const id = nextId++;
      timeouts.set(id, { at: state.nowMs + ms, fn });
      return makeHandle(id);
    },
    clearTimeout(handle: any) {
      if (handle && typeof handle === "object") timeouts.delete(handle.id);
    },
    setInterval(fn: () => void, ms: number) {
      const id = nextId++;
      intervals.set(id, { every: ms, next: state.nowMs + ms, fn });
      return makeHandle(id);
    },
    clearInterval(handle: any) {
      if (handle && typeof handle === "object") intervals.delete(handle.id);
    },
    advance(ms: number) {
      const target = state.nowMs + ms;
      while (true) {
        let nextAt = Infinity;
        let kind: "timeout" | "interval" | null = null;
        let foundId = -1;
        let found: any = null;
        for (const [id, entry] of timeouts) {
          if (entry.at < nextAt) {
            nextAt = entry.at;
            kind = "timeout";
            foundId = id;
            found = entry;
          }
        }
        for (const [id, entry] of intervals) {
          if (entry.next < nextAt) {
            nextAt = entry.next;
            kind = "interval";
            foundId = id;
            found = entry;
          }
        }
        if (kind === null || found === null || nextAt > target) break;
        state.nowMs = nextAt;
        if (kind === "timeout") {
          timeouts.delete(foundId);
          found.fn();
        } else {
          found.next += found.every;
          found.fn();
        }
      }
      state.nowMs = target;
    },
  };
  const deps = {
    now: clock.now,
    setTimeout: clock.setTimeout,
    clearTimeout: clock.clearTimeout,
    setInterval: clock.setInterval,
    clearInterval: clock.clearInterval,
  };
  return { clock, deps };
}

function createFakePi() {
  const handlers = new Map<string, Array<(event: any, ctx: any) => any>>();
  const busHandlers = new Map<string, Array<(payload: any) => any>>();
  const commands = new Map<string, any>();
  const messages: Array<{ message: any; options: any }> = [];
  const entries: Array<{ customType: string; data: any }> = [];
  const pi: any = {
    on(event: string, handler: (event: any, ctx: any) => any) {
      const list = handlers.get(event) ?? [];
      list.push(handler);
      handlers.set(event, list);
      return () => {
        handlers.set(event, (handlers.get(event) ?? []).filter((item) => item !== handler));
      };
    },
    events: {
      on(channel: string, handler: (payload: any) => any) {
        const list = busHandlers.get(channel) ?? [];
        list.push(handler);
        busHandlers.set(channel, list);
        return () => {
          busHandlers.set(channel, (busHandlers.get(channel) ?? []).filter((item) => item !== handler));
        };
      },
      emit(channel: string, payload: any) {
        for (const handler of [...(busHandlers.get(channel) ?? [])]) handler(payload);
      },
    },
    registerCommand(name: string, options: any) {
      commands.set(name, options);
    },
    sendMessage(message: any, options: any) {
      messages.push({ message, options });
    },
    appendEntry(customType: string, data: any) {
      entries.push({ customType, data });
    },
  };
  async function emit(event: string, payload: any, ctx: any) {
    for (const handler of [...(handlers.get(event) ?? [])]) {
      await handler(payload, ctx);
    }
  }
  return {
    pi,
    emit,
    emitTerminal(payload: any) {
      pi.events.emit("pi-background-tasks:terminal:v1", payload);
    },
    commands,
    messages,
    entries,
  };
}

function createCtx(branch: any[], cwd = "X:\\proj") {
  const ui = {
    notifications: [] as Array<{ message: string; level?: string }>,
    statuses: {} as Record<string, string>,
    notify(message: string, level?: string) {
      ui.notifications.push({ message, level });
    },
    setStatus(key: string, value: string) {
      ui.statuses[key] = value;
    },
  };
  const ctx: any = {
    cwd,
    sessionManager: { getBranch: () => branch },
    isIdle: () => true,
    ui,
  };
  return { ctx, ui };
}

function pushAssistant(branch: any[], message: any, ts: number) {
  branch.push({
    type: "message",
    id: `a-${branch.length}`,
    parentId: null,
    timestamp: new Date(ts).toISOString(),
    message: {
      role: "assistant",
      content: [],
      stopReason: "stop",
      timestamp: ts,
      ...message,
    },
  });
}

function pushSuccess(branch: any[], ts: number, stopReason = "stop") {
  pushAssistant(branch, { stopReason }, ts);
}

function pushError(branch: any[], errorMessage: string, ts: number, extra: any = {}) {
  pushAssistant(branch, { stopReason: "error", errorMessage, ...extra }, ts);
}

function pushCustomMessage(branch: any[], customType: string, content: any, details: any, ts: number) {
  branch.push({
    type: "custom_message",
    customType,
    content,
    display: true,
    details,
    id: `c-${branch.length}`,
    parentId: null,
    timestamp: new Date(ts).toISOString(),
  });
}

function pushBgRun(branch: any[], task: any, ts: number) {
  branch.push({
    type: "message",
    id: `t-${branch.length}`,
    parentId: null,
    timestamp: new Date(ts).toISOString(),
    message: {
      role: "toolResult",
      toolName: "bg_run",
      toolCallId: `call-${branch.length}`,
      content: [{ type: "text", text: `Started background task ${task.name} (${task.id})` }],
      details: { task },
      isError: false,
      timestamp: ts,
    },
  });
}

function pushNotification(branch: any[], task: any, ts: number) {
  pushCustomMessage(
    branch,
    "background-task-notification",
    `<background-task-notification>\n  <task-id>${task.id}</task-id>\n  <status>${task.status}</status>\n</background-task-notification>`,
    task,
    ts,
  );
}

function setup(options: { start?: number; env?: Record<string, string | undefined>; statFile?: (p: string) => any } = {}) {
  const { clock, deps } = createFakeClock(options.start);
  const branch: any[] = [];
  const fake = createFakePi();
  const { ctx, ui } = createCtx(branch);
  createXhResilience(fake.pi, {
    ...deps,
    env: options.env ?? {},
    statFile: options.statFile ?? (() => null),
  });
  return { clock, branch, fake, ctx, ui };
}

// ---------------------------------------------------------------------------
// Network error rules (mirrors displayParsers.ts)
// ---------------------------------------------------------------------------

function bgRunInput(name: string, extra: Record<string, any> = {}) {
  return { command: `echo ${name}`, name, isAgent: false, ...extra };
}

function terminalPayload(id: string, status: string, name?: string) {
  return {
    schema_version: "pi-background-tasks.extension-terminal.v1",
    task: { id, name: name ?? id, status },
  };
}

async function emitBgRunCall(fake: any, ctx: any, opts: { callId: string; name: string; input?: Record<string, any> }) {
  const input = opts.input ?? bgRunInput(opts.name);
  await fake.emit(
    "tool_call",
    { type: "tool_call", toolName: "bg_run", toolCallId: opts.callId, input },
    ctx,
  );
  return input;
}

async function emitBgRunResult(
  fake: any,
  ctx: any,
  opts: { callId: string; taskId: string; name?: string; input?: Record<string, any>; isAgent?: boolean; notifyOnCompletion?: boolean },
) {
  const input = opts.input ?? {};
  const trigger =
    typeof input.triggerOnCompletion === "boolean"
      ? input.triggerOnCompletion
      : true;
  await fake.emit(
    "tool_result",
    {
      type: "tool_result",
      toolName: "bg_run",
      toolCallId: opts.callId,
      isError: false,
      input: {},
      content: [],
      details: {
        task: {
          id: opts.taskId,
          name: opts.name ?? opts.taskId,
          outputPath: `${opts.taskId}.log`,
          status: "running",
          isAgent: opts.isAgent ?? false,
          notifyOnCompletion: opts.notifyOnCompletion ?? true,
          triggerOnCompletion: trigger,
        },
      },
    },
    ctx,
  );
}

async function startBgRun(
  fake: any,
  ctx: any,
  opts: { callId: string; taskId: string; name?: string; input?: Record<string, any>; isAgent?: boolean },
) {
  const input = await emitBgRunCall(fake, ctx, opts);
  await emitBgRunResult(fake, ctx, { ...opts, input });
  return input;
}

function wakeMessages(fake: any) {
  return fake.messages.filter((entry: any) => entry.message.customType === "xh_bg_wake");
}


test("主控：toolCallId 为空时不接管，保留原生唤醒", async () => {
  const { fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  const input = bgRunInput("x");
  await fake.emit("tool_call", { type: "tool_call", toolName: "bg_run", toolCallId: "", input }, ctx);
  assert.equal(input.triggerOnCompletion, undefined);
});

test("主控：结束事件早于 bg_run 结果到达，仍只唤醒一次", async () => {
  const { fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  const input = await emitBgRunCall(fake, ctx, { callId: "c1", name: "fast" });
  fake.emitTerminal(terminalPayload("t-fast", "completed", "fast"));
  await emitBgRunResult(fake, ctx, { callId: "c1", taskId: "t-fast", name: "fast", input });
  fake.emitTerminal(terminalPayload("t-fast", "completed", "fast"));
  assert.equal(wakeMessages(fake).length, 1);
});

test("主控：接管后 bg_run 本身报错，不留下悬挂任务，另一个任务结束立即唤醒", async () => {
  const { clock, fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  await startBgRun(fake, ctx, { callId: "ok", taskId: "t-ok", name: "ok" });
  const badInput = await emitBgRunCall(fake, ctx, { callId: "bad", name: "bad" });
  await fake.emit("tool_result", { type: "tool_result", toolName: "bg_run", toolCallId: "bad", isError: true, input: badInput, content: [{ type: "text", text: "spawn failed" }], details: {} }, ctx);
  fake.emitTerminal(terminalPayload("t-ok", "completed", "ok"));
  assert.equal(wakeMessages(fake).length, 1);
  assert.equal(clock.timeoutCount, 0);
});

test("主控：接管任务先结束、未接管任务后结束，批次在没有运行任务时立即发出", async () => {
  const { clock, fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  await startBgRun(fake, ctx, { callId: "a", taskId: "t-a", name: "a" });
  await startBgRun(fake, ctx, { callId: "b", taskId: "t-b", name: "b", input: bgRunInput("b", { triggerOnCompletion: false }) });
  fake.emitTerminal(terminalPayload("t-a", "killed", "a"));
  assert.equal(wakeMessages(fake).length, 0);
  fake.emitTerminal(terminalPayload("t-b", "completed", "b"));
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.deepEqual(wakes[0].message.details.tasks, [{ id: "t-a", name: "a", status: "killed" }]);
  assert.equal(clock.timeoutCount, 0);
});
