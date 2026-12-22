// starter-slice1/extensions/xh-resilience/arbiter.test.ts
// Batch 7 wake arbiter / config / layered-silence tests. Run: node --test starter-slice1/extensions/xh-resilience/arbiter.test.ts
import test, { after } from "node:test";
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { createXhResilience } from "./index.ts";
import { summarizeProcessTree } from "./processTree.ts";
import { createArbiter } from "./arbiter.ts";
import { isValidSessionId } from "./arbiterStateFile.ts";
import { RESILIENCE_SETTINGS } from "./xhConfig.ts";

const roots: string[] = [];
after(() => {
  for (const root of roots) {
    try {
      fs.rmSync(root, { recursive: true, force: true });
    } catch {
      // Best-effort cleanup of temp test roots.
    }
  }
});

function newRoot(): string {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "xh-resilience-b7-"));
  roots.push(root);
  return root;
}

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
  const tools = new Map<string, any>();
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
    registerTool(tool: any) {
      tools.set(tool.name, tool);
    },
    sendMessage(message: any, options: any) {
      messages.push({ message, options });
    },
    appendEntry(customType: string, data: any) {
      entries.push({ customType, data });
    },
  };
  async function emit(event: string, payload: any, ctx: any) {
    let lastResult: any;
    for (const handler of [...(handlers.get(event) ?? [])]) {
      const output = await handler(payload, ctx);
      if (output !== undefined) lastResult = output;
    }
    return lastResult;
  }
  return {
    pi,
    emit,
    emitTerminal(payload: any) {
      pi.events.emit("pi-background-tasks:terminal:v1", payload);
    },
    commands,
    tools,
    messages,
    entries,
  };
}

function createCtx(branch: any[], sessionId: any, idle: { value: boolean }, cwd = "X:\\proj") {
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
    sessionManager: { getBranch: () => branch, getSessionId: () => sessionId },
    isIdle: () => idle.value,
    ui,
  };
  return { ctx, ui };
}

function userConfigFile(root: string): string {
  return path.join(root, "xh-config", "xh-resilience.json");
}

function schemaFile(root: string): string {
  return path.join(root, "xh-config", "xh-resilience.schema.json");
}

function writeUserConfig(root: string, values: Record<string, unknown>, mtimeMs?: number): string {
  const file = userConfigFile(root);
  fs.mkdirSync(path.dirname(file), { recursive: true });
  fs.writeFileSync(file, JSON.stringify({ values, updatedAt: 0 }, null, 2) + "\n", "utf8");
  if (typeof mtimeMs === "number") fs.utimesSync(file, new Date(mtimeMs), new Date(mtimeMs));
  return file;
}

function writeStateFile(root: string, state: Record<string, unknown>, sessionId = "sess-1"): void {
  fs.mkdirSync(stateDir(root), { recursive: true });
  fs.writeFileSync(path.join(stateDir(root), sessionId + ".json"), JSON.stringify(state, null, 2) + "\n", "utf8");
}

function readSchema(root: string): any {
  return JSON.parse(fs.readFileSync(schemaFile(root), "utf8"));
}

function stateDir(root: string): string {
  return path.join(root, "xh-arbiter");
}

function readState(root: string, sessionId = "sess-1"): any {
  return JSON.parse(fs.readFileSync(path.join(stateDir(root), sessionId + ".json"), "utf8"));
}

function stateOrNull(root: string, sessionId = "sess-1"): any {
  try {
    return readState(root, sessionId);
  } catch {
    return null;
  }
}

async function flushAsync(times = 8): Promise<void> {
  for (let i = 0; i < times; i++) await Promise.resolve();
}

interface SetupOptions {
  start?: number;
  env?: Record<string, string | undefined>;
  statFile?: (p: string) => any;
  piAgentRoot?: string;
  sessionId?: any;
  queryProcessTree?: (pid: number) => any;
  userValues?: Record<string, unknown>;
  branch?: any[];
}

function setup(options: SetupOptions = {}) {
  const root = options.piAgentRoot ?? newRoot();
  const start = options.start ?? 1_800_000_000_000;
  const { clock, deps } = createFakeClock(start);
  if (options.userValues !== undefined) writeUserConfig(root, options.userValues, start);
  const branch: any[] = options.branch ?? [];
  const idle = { value: true };
  const sessionId = "sessionId" in options ? options.sessionId : "sess-1";
  const { ctx, ui } = createCtx(branch, sessionId, idle);
  const fake = createFakePi();
  const logs: string[] = [];
  createXhResilience(fake.pi, {
    ...deps,
    env: options.env ?? {},
    statFile: options.statFile ?? (() => null),
    piAgentRoot: root,
    queryProcessTree: options.queryProcessTree,
    log: (message: string) => logs.push(message),
  });
  return { clock, branch, fake, ctx, ui, idle, root, logs };
}

function pushAssistant(branch: any[], message: any, ts: number) {
  branch.push({
    type: "message",
    id: "a-" + branch.length,
    parentId: null,
    timestamp: new Date(ts).toISOString(),
    message: { role: "assistant", content: [], stopReason: "stop", timestamp: ts, ...message },
  });
}

function pushError(branch: any[], errorMessage: string, ts: number) {
  pushAssistant(branch, { stopReason: "error", errorMessage }, ts);
}

function pushCustomMessage(branch: any[], customType: string, content: any, details: any, ts: number) {
  branch.push({
    type: "custom_message",
    customType,
    content,
    display: true,
    details,
    id: "c-" + branch.length,
    parentId: null,
    timestamp: new Date(ts).toISOString(),
  });
}

function pushCustomEntry(branch: any[], customType: string, data: any, ts: number) {
  branch.push({
    type: "custom",
    customType,
    data,
    id: "ce-" + branch.length,
    parentId: null,
    timestamp: new Date(ts).toISOString(),
  });
}

function pushBgRun(branch: any[], task: any, ts: number) {
  branch.push({
    type: "message",
    id: "t-" + branch.length,
    parentId: null,
    timestamp: new Date(ts).toISOString(),
    message: {
      role: "toolResult",
      toolName: "bg_run",
      toolCallId: "call-" + branch.length,
      content: [{ type: "text", text: "Started background task " + task.name + " (" + task.id + ")" }],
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
    "<background-task-notification>\n  <task-id>" + task.id + "</task-id>\n  <status>" + task.status + "</status>\n</background-task-notification>",
    task,
    ts,
  );
}

function pushUser(branch: any[], text: string, ts: number) {
  branch.push({
    type: "message",
    id: "u-" + branch.length,
    parentId: null,
    timestamp: new Date(ts).toISOString(),
    message: { role: "user", content: text, timestamp: ts },
  });
}

function pushAsk(branch: any[], ts: number, question = "要用哪种汇总口径？") {
  branch.push({
    type: "message",
    id: "ask-" + branch.length,
    parentId: null,
    timestamp: new Date(ts).toISOString(),
    message: {
      role: "toolResult",
      toolName: "ask_user",
      toolCallId: "call-ask",
      content: [{ type: "text", text: question }],
      details: { interventionRequired: true, ask: { question } },
      isError: false,
      timestamp: ts,
    },
  });
}

function bgRunInput(name: string, extra: Record<string, any> = {}) {
  return { command: "echo " + name, name, isAgent: false, ...extra };
}

function terminalPayload(id: string, status: string, name?: string) {
  return {
    schema_version: "pi-background-tasks.extension-terminal.v1",
    task: { id, name: name ?? id, status },
  };
}

async function emitBgRunResult(
  fake: any,
  ctx: any,
  opts: { callId: string; taskId: string; name?: string; pid?: number; input?: Record<string, any> },
) {
  const input = opts.input ?? {};
  const trigger = typeof input.triggerOnCompletion === "boolean" ? input.triggerOnCompletion : true;
  const task: any = {
    id: opts.taskId,
    name: opts.name ?? opts.taskId,
    outputPath: opts.taskId + ".log",
    status: "running",
    isAgent: false,
    notifyOnCompletion: true,
    triggerOnCompletion: trigger,
  };
  if (typeof opts.pid === "number") task.pid = opts.pid;
  await fake.emit(
    "tool_result",
    {
      type: "tool_result",
      toolName: "bg_run",
      toolCallId: opts.callId,
      isError: false,
      input: {},
      content: [],
      details: { task },
    },
    ctx,
  );
}

async function startBgRun(
  fake: any,
  ctx: any,
  opts: { callId: string; taskId: string; name?: string; pid?: number; input?: Record<string, any> },
) {
  const input = opts.input ?? bgRunInput(opts.name ?? opts.taskId);
  await fake.emit("tool_call", { type: "tool_call", toolName: "bg_run", toolCallId: opts.callId, input }, ctx);
  await emitBgRunResult(fake, ctx, { ...opts, input });
  return input;
}

async function emitRunningToolResult(
  fake: any,
  ctx: any,
  opts: { taskId: string; name?: string; pid?: number },
) {
  const task: any = {
    id: opts.taskId,
    name: opts.name ?? opts.taskId,
    outputPath: opts.taskId + ".log",
    status: "running",
    isAgent: false,
  };
  if (typeof opts.pid === "number") task.pid = opts.pid;
  await fake.emit(
    "tool_result",
    {
      type: "tool_result",
      toolName: "bg_run",
      toolCallId: "direct-" + opts.taskId,
      isError: false,
      input: {},
      content: [],
      details: { task },
    },
    ctx,
  );
}

function wakeMessages(fake: any) {
  return fake.messages.filter((entry: any) => entry.message.customType === "xh_bg_wake");
}

function resumeMessages(fake: any) {
  return fake.messages.filter((entry: any) => entry.message.customType === "xh_net_resume");
}

async function startSession(fake: any, ctx: any) {
  await fake.emit("session_start", { type: "session_start", reason: "startup" }, ctx);
}

// ---------------------------------------------------------------------------
// 1-4: one queue, boundary dispatch, review before send, merged one message
// ---------------------------------------------------------------------------

test("仲裁1：A 结束时模型在跑不开新轮；边界只发一条，失败/超时排在正常完成前", async () => {
  const { clock, fake, ctx, idle, root } = setup();
  await startSession(fake, ctx);
  await startBgRun(fake, ctx, { callId: "c-a", taskId: "t-a", name: "任务A" });
  await startBgRun(fake, ctx, { callId: "c-b", taskId: "t-b", name: "任务B" });
  idle.value = false;
  fake.emitTerminal(terminalPayload("t-a", "completed", "任务A"));
  assert.equal(wakeMessages(fake).length, 0, "模型正在跑：不插话，不开新轮");
  assert.equal(readState(root).queueLength, 1);
  assert.equal(readState(root).finalSettled, false);
  fake.emitTerminal(terminalPayload("t-b", "failed", "任务B"));
  assert.equal(wakeMessages(fake).length, 0, "仍然只在队列里");
  assert.equal(readState(root).queueLength, 2);
  idle.value = true;
  clock.advance(1_000);
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1, "边界只发一条，只开一轮");
  assert.equal(fake.messages.length, 1);
  assert.equal(wakes[0].message.display, true);
  assert.equal(wakes[0].options.triggerTurn, true);
  assert.equal(wakes[0].options.deliverAs, "followUp");
  const content = wakes[0].message.content as string;
  assert.ok(content.startsWith("[XH_BG_WAKE]"));
  assert.ok(content.indexOf("任务B (failed)") < content.indexOf("任务A (completed)"), "失败排在正常完成前");
  assert.deepEqual(wakes[0].message.details.tasks, [
    { id: "t-b", name: "任务B", status: "failed" },
    { id: "t-a", name: "任务A", status: "completed" },
  ]);
  assert.deepEqual(wakes[0].message.details.stalls, []);
  let state = readState(root);
  assert.equal(state.autoTurns, 1);
  assert.equal(state.queueLength, 0);
  assert.equal(state.runningBgTasks, 0);
  assert.equal(state.paused, null);
  assert.equal(state.finalSettled, false, "刚发出自动轮，还没落定");
  await fake.emit("agent_start", { type: "agent_start" }, ctx);
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  state = readState(root);
  assert.equal(state.finalSettled, true);
  assert.equal(state.lastSettledAt, clock.nowMs);
});

test("仲裁2：A 结束同时 B 疑似卡住，合成一条：失败 → 疑似卡住 → 正常完成", async () => {
  const { clock, fake, ctx, idle, root } = setup({ env: { XH_BG_STALL_MINUTES: "1" } });
  await startSession(fake, ctx);
  await startBgRun(fake, ctx, { callId: "c-a", taskId: "t-a", name: "任务A" });
  await startBgRun(fake, ctx, { callId: "c-b", taskId: "t-b", name: "任务B" });
  await startBgRun(fake, ctx, { callId: "c-c", taskId: "t-c", name: "任务C" });
  idle.value = false;
  fake.emitTerminal(terminalPayload("t-a", "failed", "任务A"));
  fake.emitTerminal(terminalPayload("t-c", "completed", "任务C"));
  clock.advance(60_000);
  assert.equal(wakeMessages(fake).length, 0, "模型仍在跑，三个事件都在队列里");
  assert.equal(readState(root).queueLength, 3);
  idle.value = true;
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1, "合成一条，只开一轮");
  assert.equal(fake.messages.length, 1);
  const content = wakes[0].message.content as string;
  const iFailed = content.indexOf("任务A (failed)");
  const iStall = content.indexOf("任务B (no output for 1m, may be stuck)");
  const iDone = content.indexOf("任务C (completed)");
  assert.ok(iFailed >= 0 && iStall >= 0 && iDone >= 0, content);
  assert.ok(iFailed < iStall && iStall < iDone, "失败/超时 → 疑似卡住 → 正常完成");
  assert.deepEqual(wakes[0].message.details.tasks, [
    { id: "t-a", name: "任务A", status: "failed" },
    { id: "t-c", name: "任务C", status: "completed" },
  ]);
  assert.deepEqual(wakes[0].message.details.stalls, [
    {
      taskId: "t-b",
      name: "任务B",
      minutes: 1,
      silentMs: 60_000,
      thresholdMs: 60_000,
      outputPath: path.resolve("X:\\proj", "t-b.log"),
    },
  ]);
  assert.equal(readState(root).runningBgTasks, 1, "B 仍在运行");
});

test("仲裁3a：B 疑似卡住，复核时已结束：看门狗作废，只报结束", async () => {
  const { clock, fake, ctx, idle, root } = setup({ env: { XH_BG_STALL_MINUTES: "1" } });
  await startSession(fake, ctx);
  await startBgRun(fake, ctx, { callId: "c-b", taskId: "t-b", name: "任务B" });
  idle.value = false;
  clock.advance(60_000);
  assert.equal(wakeMessages(fake).length, 0);
  assert.equal(readState(root).queueLength, 1, "看门狗事件已入队");
  fake.emitTerminal(terminalPayload("t-b", "completed", "任务B"));
  assert.equal(readState(root).queueLength, 1, "同一任务只留最新状态（结束事件替换 stall）");
  idle.value = true;
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.deepEqual(wakes[0].message.details.tasks, [{ id: "t-b", name: "任务B", status: "completed" }]);
  assert.deepEqual(wakes[0].message.details.stalls, []);
  assert.equal((wakes[0].message.content as string).includes("stalled"), false);
});

test("仲裁3b：看门狗报的任务又有了新输出：发前复核丢掉 stale stall", async () => {
  let st: any = { size: 10, mtimeMs: 1 };
  const { clock, fake, ctx, idle, root } = setup({ env: { XH_BG_STALL_MINUTES: "1" }, statFile: () => st });
  await startSession(fake, ctx);
  idle.value = false;
  await emitRunningToolResult(fake, ctx, { taskId: "t-b", name: "任务B" });
  clock.advance(60_000);
  assert.equal(readState(root).queueLength, 1);
  st = { size: 20, mtimeMs: 2 };
  idle.value = true;
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  assert.equal(wakeMessages(fake).length, 0, "有新输出后不再报卡住");
  assert.equal(fake.messages.length, 0);
  assert.equal(readState(root).queueLength, 0);
});

test("仲裁3c：模型本轮已经读过的任务结束通知：丢掉不重复唤醒", async () => {
  const { clock, branch, fake, ctx, idle, root } = setup();
  await startSession(fake, ctx);
  await startBgRun(fake, ctx, { callId: "c-a", taskId: "t-a", name: "任务A" });
  idle.value = false;
  fake.emitTerminal(terminalPayload("t-a", "failed", "任务A"));
  pushNotification(branch, { id: "t-a", name: "任务A", status: "failed" }, clock.nowMs - 10);
  pushAssistant(branch, { stopReason: "stop" }, clock.nowMs - 5);
  idle.value = true;
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  assert.equal(wakeMessages(fake).length, 0);
  assert.equal(readState(root).queueLength, 0);
  // A later duplicate terminal event is remembered as already woken.
  fake.emitTerminal(terminalPayload("t-a", "failed", "任务A"));
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  assert.equal(wakeMessages(fake).length, 0);
});

test("仲裁3d：仲裁器队列内同一任务只保留最新状态（模块级）", async () => {
  const dir = newRoot();
  const { clock, deps } = createFakeClock();
  const sent: any[] = [];
  const arbiter = createArbiter({
    now: clock.now,
    setTimeout: clock.setTimeout,
    clearTimeout: clock.clearTimeout,
    sendMessage: (message: any) => sent.push(message),
    piAgentRoot: dir,
    getRunningBgTasks: () => 0,
    isBusy: () => false,
  });
  const ctx = createCtx([], "sess-unit", { value: true }).ctx;
  arbiter.setContext(ctx);
  arbiter.enqueueTerminal({ taskId: "t1", name: "任务1", status: "completed", endedAt: 1 });
  arbiter.enqueueTerminal({ taskId: "t1", name: "任务1", status: "failed", endedAt: 2 });
  assert.equal(arbiter.getQueueLength(), 1);
  arbiter.pump(ctx, []);
  assert.equal(sent.length, 1);
  assert.deepEqual(sent[0].details.tasks, [{ id: "t1", name: "任务1", status: "failed" }]);
  assert.deepEqual(sent[0].details.stalls, []);
});

test("仲裁1b：agent_start 标记一轮进行中，事件不打断；同一任务连续终态只留最新状态", async () => {
  const { fake, ctx, root } = setup();
  await startSession(fake, ctx);
  await startBgRun(fake, ctx, { callId: "c-a", taskId: "t-a", name: "任务A" });
  await fake.emit("agent_start", { type: "agent_start" }, ctx);
  fake.emitTerminal(terminalPayload("t-a", "completed", "任务A"));
  assert.equal(wakeMessages(fake).length, 0, "一轮进行中不插话（即使宿主仍报 idle）");
  assert.equal(readState(root).queueLength, 1);
  fake.emitTerminal(terminalPayload("t-a", "failed", "任务A"));
  assert.equal(wakeMessages(fake).length, 0);
  assert.equal(readState(root).queueLength, 1, "同一任务只留最新状态");
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.deepEqual(wakes[0].message.details.tasks, [{ id: "t-a", name: "任务A", status: "failed" }]);
  assert.deepEqual(wakes[0].message.details.stalls, []);
  assert.ok((wakes[0].message.content as string).includes("任务A (failed)"));
});

// ---------------------------------------------------------------------------
// 5: user first; ask_user; abort; gate; resume merge
// ---------------------------------------------------------------------------

test("仲裁4：等用户回答（ask_user 挂起）时事件只攒着不开轮；回答后摘要随那一轮上下文", async () => {
  const { clock, branch, fake, ctx, root } = setup();
  await startSession(fake, ctx);
  pushAsk(branch, clock.nowMs);
  await startBgRun(fake, ctx, { callId: "c-a", taskId: "t-a", name: "任务A" });
  fake.emitTerminal(terminalPayload("t-a", "failed", "任务A"));
  assert.equal(wakeMessages(fake).length, 0, "等回答时绝不开唤醒轮");
  assert.equal(fake.messages.length, 0);
  let state = readState(root);
  assert.equal(state.paused, "ask");
  assert.equal(state.queueLength, 1);
  assert.equal(state.finalSettled, false);
  assert.equal(state.runningBgTasks, 0);

  const sentBefore = fake.messages.length;
  const entriesBefore = fake.entries.length;
  await fake.emit("input", { type: "input", text: "选第一种", source: "interactive" }, ctx);
  state = readState(root);
  assert.equal(state.paused, null);
  assert.equal(state.queueLength, 0);
  assert.equal(fake.messages.length, sentBefore, "用户在队列非空时发消息：不额外开唤醒轮");
  pushUser(branch, "选第一种", clock.nowMs);
  await fake.emit("before_agent_start", { type: "before_agent_start", messageType: "user", prompt: "选第一种" }, ctx);
  const original = { role: "user", content: "选第一种" };
  const messages = [{ role: "assistant", content: "要用哪种汇总口径？" }, original];
  const result = await fake.emit("context", { type: "context", messages }, ctx);
  assert.ok(result && Array.isArray(result.messages));
  assert.equal(result.messages.length, 2);
  assert.equal(messages[1].content, "选第一种", "不改原消息对象 / 用户原话");
  const injected = result.messages[1].content as string;
  assert.ok(injected.startsWith("选第一种\n\n[XH_PENDING_EVENTS] "));
  assert.ok(injected.includes("任务A (failed)"));
  assert.equal(fake.messages.length, sentBefore, "摘要不调用 sendMessage");
  assert.equal(fake.entries.length, entriesBefore, "摘要不调用 appendEntry");
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  assert.equal(fake.messages.length, sentBefore);
  const again = await fake.emit("context", { type: "context", messages }, ctx);
  // 主控验收改：同一条用户消息每次都贴回同一段摘要（前缀一致、缓存不断），且不重复叠加。
  assert.ok(again && Array.isArray(again.messages));
  assert.equal(again.messages[1].content, injected, "后续请求贴回同一段摘要");
  assert.equal((again.messages[1].content as string).split("[XH_PENDING_EVENTS]").length, 2, "只贴一段");
});

test("仲裁5：用户在队列非空时发消息：摘要只进 context 返回的消息，不显示、不写会话记录", async () => {
  const { fake, ctx, idle, root, clock } = setup();
  await startSession(fake, ctx);
  await startBgRun(fake, ctx, { callId: "c-a", taskId: "t-a", name: "任务A" });
  await startBgRun(fake, ctx, { callId: "c-b", taskId: "t-b", name: "任务B" });
  idle.value = false;
  fake.emitTerminal(terminalPayload("t-a", "failed", "任务A"));
  fake.emitTerminal(terminalPayload("t-b", "completed", "任务B"));
  assert.equal(readState(root).queueLength, 2);
  await fake.emit("input", { type: "input", text: "先看看别的", source: "interactive" }, ctx);
  assert.equal(wakeMessages(fake).length, 0, "不再单独开唤醒轮");
  assert.equal(fake.messages.length, 0);
  assert.equal(fake.entries.length, 0);
  let state = readState(root);
  assert.equal(state.queueLength, 0);
  assert.equal(state.paused, null);
  assert.equal(state.autoTurns, 0);
  const messages = [
    { role: "user", content: "第一句", timestamp: clock.nowMs - 1000 },
    { role: "assistant", content: "好的", timestamp: clock.nowMs - 500 },
    { role: "user", content: "先看看别的" },
  ];
  const result = await fake.emit("context", { type: "context", messages }, ctx);
  assert.ok(result && Array.isArray(result.messages));
  const text = result.messages[2].content as string;
  assert.ok(text.startsWith("先看看别的\n\n[XH_PENDING_EVENTS] "));
  assert.ok(text.includes("任务A (failed)"));
  assert.ok(text.includes("任务B") && text.includes("completed"));
  const summaryLine = text.split("\n\n")[1];
  assert.equal(summaryLine.includes("\n"), false, "摘要只有一行");
  assert.equal(messages[2].content, "先看看别的");
  assert.equal(JSON.stringify(result).includes("XH_PENDING_EVENTS"), true);
  assert.equal(fake.messages.length, 0, "没有 sendMessage");
  assert.equal(fake.entries.length, 0, "没有 appendEntry");
  // Array content blocks are also supported and remain non-destructive.
  const arrMessages = [{ role: "user", content: [{ type: "text", text: "hi" }] }];
  // (pending summary already consumed above; verify no duplicate on second call)
  const second = await fake.emit("context", { type: "context", messages: arrMessages }, ctx);
  assert.equal(second, undefined);
  idle.value = true;
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  assert.equal(wakeMessages(fake).length, 0, "队列已清空，不会再补一轮");
});

test("仲裁5b：摘要也支持数组 content，只追加文本块且原数组不变", async () => {
  const { fake, ctx, idle } = setup();
  await startSession(fake, ctx);
  await startBgRun(fake, ctx, { callId: "c-a", taskId: "t-a", name: "任务A" });
  idle.value = false;
  fake.emitTerminal(terminalPayload("t-a", "completed", "任务A"));
  await fake.emit("input", { type: "input", text: "继续", source: "interactive" }, ctx);
  const originalBlocks = [{ type: "text", text: "继续" }];
  const messages = [{ role: "user", content: originalBlocks }];
  const result = await fake.emit("context", { type: "context", messages }, ctx);
  assert.equal(originalBlocks.length, 1);
  assert.equal(messages[0].content, originalBlocks);
  assert.equal(result.messages[0].content.length, 2);
  assert.ok(String(result.messages[0].content[1].text).startsWith("[XH_PENDING_EVENTS] "));
});

test("仲裁6：用户中止一轮后不自动发；队列保留到下次用户消息时附摘要", async () => {
  const { clock, fake, ctx, idle, root } = setup();
  await startSession(fake, ctx);
  await startBgRun(fake, ctx, { callId: "c-a", taskId: "t-a", name: "任务A" });
  idle.value = false;
  fake.emitTerminal(terminalPayload("t-a", "failed", "任务A"));
  idle.value = true;
  await fake.emit("agent_settled", { type: "agent_settled", aborted: true }, ctx);
  assert.equal(wakeMessages(fake).length, 0, "中止后不自动发");
  assert.equal(fake.messages.length, 0);
  let state = readState(root);
  assert.equal(state.queueLength, 1);
  assert.equal(state.paused, null);
  assert.equal(state.finalSettled, false);
  await startBgRun(fake, ctx, { callId: "c-b", taskId: "t-b", name: "任务B" });
  fake.emitTerminal(terminalPayload("t-b", "completed", "任务B"));
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  assert.equal(wakeMessages(fake).length, 0, "中止后新的自动事件也等用户消息");
  assert.equal(readState(root).queueLength, 2);
  await fake.emit("input", { type: "input", text: "继续吧", source: "interactive" }, ctx);
  assert.equal(fake.messages.length, 0);
  const result = await fake.emit(
    "context",
    { type: "context", messages: [{ role: "user", content: "继续吧" }] },
    ctx,
  );
  assert.ok(result.messages[0].content.includes("[XH_PENDING_EVENTS]"));
  assert.ok(result.messages[0].content.includes("任务A"));
  assert.ok(result.messages[0].content.includes("任务B"));
  assert.equal(readState(root).queueLength, 0);
  clock.advance(1_000_000);
  assert.equal(fake.messages.length, 0);
});

test("仲裁7：门禁进行中唤醒等门禁走完；paused=gate，走完后恢复发送", async () => {
  const { clock, branch, fake, ctx, root } = setup();
  await startSession(fake, ctx);
  pushCustomMessage(branch, "orch_settle_gate", "[SETTLE_GATE 1/6] open tasks remain", undefined, clock.nowMs);
  await startBgRun(fake, ctx, { callId: "c-a", taskId: "t-a", name: "任务A" });
  fake.emitTerminal(terminalPayload("t-a", "completed", "任务A"));
  assert.equal(wakeMessages(fake).length, 0, "门禁打回进行中不发");
  let state = readState(root);
  assert.equal(state.paused, "gate");
  assert.equal(state.queueLength, 1);
  assert.equal(state.finalSettled, false);
  pushCustomEntry(branch, "orch_task_state", { settleRetries: 0 }, clock.nowMs + 1);
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1, "门禁走完后同一个边界发出");
  assert.deepEqual(wakes[0].message.details.tasks, [{ id: "t-a", name: "任务A", status: "completed" }]);
  state = readState(root);
  assert.equal(state.paused, null);
  assert.equal(state.queueLength, 0);
});

test("仲裁8：断线续跑和唤醒同时到期：只发续跑一条，队列摘要并入续跑消息", async () => {
  const start = 1_800_000_000_000;
  const { clock, branch, fake, ctx, root } = setup({ start });
  await startSession(fake, ctx);
  pushError(branch, "Connection reset by peer", start);
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  let state = readState(root);
  assert.equal(state.finalSettled, false, "等待续跑定时器不算最终完成");
  assert.equal(clock.timeoutCount, 1);
  clock.advance(10_000);
  await startBgRun(fake, ctx, { callId: "c-a", taskId: "t-a", name: "任务A" });
  fake.emitTerminal(terminalPayload("t-a", "completed", "任务A"));
  assert.equal(wakeMessages(fake).length, 0, "续跑等待期间先攒着");
  assert.equal(readState(root).queueLength, 1);
  clock.advance(19_999);
  assert.equal(fake.messages.length, 0);
  clock.advance(1);
  assert.equal(fake.messages.length, 1, "只发一条");
  assert.equal(wakeMessages(fake).length, 0, "不再单独发唤醒");
  const resumes = resumeMessages(fake);
  assert.equal(resumes.length, 1);
  const content = resumes[0].message.content as string;
  assert.ok(content.startsWith("网络中断后自动续跑（第 1/3 次）。请从中断处继续，不要重复已完成的步骤。"));
  assert.ok(content.includes("\n\n[XH_PENDING_EVENTS] "));
  assert.ok(content.includes("任务A") && content.includes("completed"));
  assert.deepEqual(resumes[0].message.details, {
    attempt: 1,
    max: 3,
    delayMs: 30_000,
    erroredAt: start,
    errorMessage: "Connection reset by peer",
  });
  assert.equal(resumes[0].options.triggerTurn, true);
  assert.equal(resumes[0].options.deliverAs, "followUp");
  state = readState(root);
  assert.equal(state.queueLength, 0);
  assert.equal(state.autoTurns, 1);
  assert.equal(state.paused, null);
});

// ---------------------------------------------------------------------------
// 7-8: budget, alerts, escalation
// ---------------------------------------------------------------------------

test("仲裁9：连续 6 轮自动唤醒后暂停并发告警；用户消息清零并解决，1 小时后清理", async () => {
  const { clock, fake, ctx, idle, root } = setup();
  await startSession(fake, ctx);
  for (let i = 1; i <= 6; i++) {
    await startBgRun(fake, ctx, { callId: "c" + i, taskId: "t" + i, name: "job" + i });
    idle.value = false;
    fake.emitTerminal(terminalPayload("t" + i, "completed", "job" + i));
    assert.equal(wakeMessages(fake).length, i - 1, "hold while running #" + i);
    idle.value = true;
    await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
    assert.equal(wakeMessages(fake).length, i, "wake #" + i);
  }
  let state = readState(root);
  assert.equal(state.autoTurns, 6);
  assert.equal(state.paused, "budget");
  assert.equal(state.alerts.length, 1);
  assert.equal(state.alerts[0].kind, "budget_paused");
  assert.equal(state.alerts[0].taskId, null);
  assert.equal(state.alerts[0].taskName, null);
  assert.equal(state.alerts[0].text, "自动唤醒已连续 6 轮，已暂停自动唤醒，等你处理");
  assert.equal(state.alerts[0].resolved, false);
  assert.equal(state.finalSettled, false);

  // 7th event: no more automatic turns, alert already present, queue kept.
  await startBgRun(fake, ctx, { callId: "c7", taskId: "t7", name: "job7" });
  idle.value = false;
  fake.emitTerminal(terminalPayload("t7", "completed", "job7"));
  idle.value = true;
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  assert.equal(wakeMessages(fake).length, 6, "到上限后停发");
  state = readState(root);
  assert.equal(state.queueLength, 1);
  assert.equal(state.paused, "budget");
  assert.equal(state.alerts.length, 1, "告警不重复堆叠");
  assert.equal(state.autoTurns, 6);

  const sentBefore = fake.messages.length;
  const entriesBefore = fake.entries.length;
  await fake.emit("input", { type: "input", text: "我看看", source: "interactive" }, ctx);
  state = readState(root);
  assert.equal(state.autoTurns, 0, "用户发任何消息后计数清零");
  assert.equal(state.paused, null);
  assert.equal(state.queueLength, 0);
  assert.equal(state.alerts.length, 1);
  assert.equal(state.alerts[0].resolved, true);
  assert.equal(fake.messages.length, sentBefore);
  assert.equal(fake.entries.length, entriesBefore);
  const result = await fake.emit("context", { type: "context", messages: [{ role: "user", content: "我看看" }] }, ctx);
  assert.ok(result.messages[0].content.includes("[XH_PENDING_EVENTS]"));
  assert.ok(result.messages[0].content.includes("job7"));
  assert.equal(fake.messages.length, sentBefore, "摘要不调用 sendMessage");
  assert.equal(fake.entries.length, entriesBefore, "摘要不调用 appendEntry");

  const resolvedAt = clock.nowMs;
  clock.advance(3_600_000 - 1);
  assert.equal(readState(root).alerts.length, 1, "未满 1 小时保留");
  assert.equal(readState(root).alerts[0].resolved, true);
  clock.advance(1);
  assert.deepEqual(readState(root).alerts, [], "已解决告警 1 小时后清理");
  assert.ok(clock.nowMs - resolvedAt === 3_600_000);
});

test("仲裁10：同一任务两段沉默：第二段不唤醒模型，改发 task_stuck 告警；任务结束解决、1 小时清理", async () => {
  let st: any = { size: 10, mtimeMs: 1 };
  const start = 1_800_000_000_000;
  const { clock, fake, ctx, idle, root } = setup({ start, env: { XH_BG_STALL_MINUTES: "1" }, statFile: () => st });
  await startSession(fake, ctx);
  await emitRunningToolResult(fake, ctx, { taskId: "t-b", name: "卡住的 B" });
  clock.advance(60_000);
  assert.equal(wakeMessages(fake).length, 1, "第一段静默照常唤醒");
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  st = { size: 20, mtimeMs: 2 };
  clock.advance(30_000); // observe new output -> first output baseline
  assert.equal(wakeMessages(fake).length, 1);
  clock.advance(30_000); // silent 30 s < 60 s
  assert.equal(wakeMessages(fake).length, 1);
  clock.advance(30_000); // second silence segment reaches threshold
  assert.equal(wakeMessages(fake).length, 1, "第二段静默不再唤醒模型");
  assert.equal(fake.messages.length, 1);
  let state = readState(root);
  assert.equal(state.alerts.length, 1);
  assert.equal(state.alerts[0].kind, "task_stuck");
  assert.equal(state.alerts[0].taskId, "t-b");
  assert.equal(state.alerts[0].taskName, "卡住的 B");
  assert.equal(state.alerts[0].resolved, false);
  assert.equal(typeof state.alerts[0].text, "string");
  assert.ok(state.alerts[0].text.includes("疑似卡住"));
  assert.ok(state.alerts[0].text.includes("卡住的 B"));
  assert.equal(state.paused, null, "task_stuck 不是暂停原因");
  assert.equal(state.finalSettled, false, "任务仍在运行");
  fake.emitTerminal(terminalPayload("t-b", "completed", "卡住的 B"));
  state = readState(root);
  assert.equal(state.alerts.length, 1);
  assert.equal(state.alerts[0].resolved, true, "任务结束后告警标已解决");
  assert.equal(state.runningBgTasks, 0);
  assert.equal(wakeMessages(fake).length, 1, "非接管任务的结束事件不额外唤醒");
  clock.advance(3_600_000 - 1);
  assert.equal(readState(root).alerts.length, 1);
  clock.advance(1);
  assert.deepEqual(readState(root).alerts, []);
  idle.value = true;
});

// ---------------------------------------------------------------------------
// State file / finalSettled / invalid id / cleanup
// ---------------------------------------------------------------------------

test("状态文件：字段齐全，finalSettled 随运行中任务、队列、自动轮落定变化，原子写无残留 tmp", async () => {
  const { clock, fake, ctx, idle, root } = setup();
  await startSession(fake, ctx);
  let state = readState(root);
  assert.deepEqual(Object.keys(state), [
    "sessionId",
    "queueLength",
    "paused",
    "autoTurns",
    "maxAutoTurns",
    "runningBgTasks",
    "finalSettled",
    "lastSettledAt",
    "alerts",
    "pending",
    "ownerPid",
    "updatedAt",
  ]);
  assert.equal(state.sessionId, "sess-1");
  assert.equal(state.queueLength, 0);
  assert.equal(state.paused, null);
  assert.equal(state.autoTurns, 0);
  assert.equal(state.maxAutoTurns, 6);
  assert.equal(state.runningBgTasks, 0);
  assert.equal(state.finalSettled, true);
  assert.equal(state.lastSettledAt, 0);
  assert.deepEqual(state.alerts, []);
  assert.deepEqual(state.pending, []);
  assert.equal(state.updatedAt, clock.nowMs);
  assert.deepEqual(fs.readdirSync(stateDir(root)), ["sess-1.json"], "没有残留临时文件");

  await startBgRun(fake, ctx, { callId: "c-a", taskId: "t-a", name: "任务A" });
  state = readState(root);
  assert.equal(state.runningBgTasks, 1);
  assert.equal(state.finalSettled, false, "有运行中的后台任务不算最终完成");

  idle.value = false;
  clock.advance(500);
  fake.emitTerminal(terminalPayload("t-a", "completed", "任务A"));
  state = readState(root);
  assert.equal(state.queueLength, 1);
  assert.equal(state.runningBgTasks, 0);
  assert.equal(state.finalSettled, false, "队列非空不算最终完成");
  assert.equal(state.lastSettledAt, 0);

  idle.value = true;
  clock.advance(500);
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  state = readState(root);
  assert.equal(state.queueLength, 0);
  assert.equal(state.autoTurns, 1);
  assert.equal(state.paused, null);
  assert.equal(state.finalSettled, false, "刚发出的自动轮还没落定");
  assert.equal(state.lastSettledAt, clock.nowMs);
  await fake.emit("agent_start", { type: "agent_start" }, ctx);
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  state = readState(root);
  assert.equal(state.finalSettled, true, "停下、无后台任务、队列空、无暂停原因");
  assert.equal(state.autoTurns, 1);
  assert.deepEqual(fs.readdirSync(stateDir(root)), ["sess-1.json"]);
});

test("状态文件：非法会话 id 一律不写文件；session_start 清理超过 30 天未更新的旧文件", async () => {
  const badIds: any[] = ["../evil", "a/b", "a\\b", "bad.id", "", "x".repeat(129), "a b", null, undefined];
  for (const bad of badIds) {
    const { fake, ctx, root } = setup({ sessionId: bad });
    await startSession(fake, ctx);
    await emitRunningToolResult(fake, ctx, { taskId: "t1", name: "任务" });
    fake.emitTerminal(terminalPayload("t1", "completed", "任务"));
    assert.equal(fs.existsSync(stateDir(root)), false, "不应为非法 id 写状态文件: " + String(bad));
  }
  assert.equal(isValidSessionId("abc_123-XYZ"), true);
  assert.equal(isValidSessionId("..\\x"), false);
  assert.equal(isValidSessionId("a".repeat(128)), true);
  assert.equal(isValidSessionId("a".repeat(129)), false);

  const root = newRoot();
  const start = 1_800_000_000_000;
  const dir = stateDir(root);
  fs.mkdirSync(dir, { recursive: true });
  const oldFile = path.join(dir, "old-session.json");
  const freshFile = path.join(dir, "fresh-session.json");
  fs.writeFileSync(oldFile, "{}", "utf8");
  fs.writeFileSync(freshFile, "{}", "utf8");
  fs.utimesSync(oldFile, new Date(start - 31 * 24 * 3_600_000), new Date(start - 31 * 24 * 3_600_000));
  fs.utimesSync(freshFile, new Date(start - 60 * 3_600_000), new Date(start - 60 * 3_600_000));
  const { fake, ctx } = setup({ piAgentRoot: root, start });
  await startSession(fake, ctx);
  assert.equal(fs.existsSync(oldFile), false, "超过 30 天未更新的删除");
  assert.equal(fs.existsSync(freshFile), true, "停了一个周末的保留");
  assert.equal(fs.existsSync(path.join(dir, "sess-1.json")), true, "当前会话状态写入");
});

// ---------------------------------------------------------------------------
// Config (Batch 7 section 7.2 / 7.5)
// ---------------------------------------------------------------------------

test("配置1：加载即写说明文件：7 项齐全，中文 label/help，effective/source 默认为 default", () => {
  const start = 1_800_000_000_000;
  const { root, clock, fake, ctx } = setup({ start });
  const schema = readSchema(root);
  assert.equal(schema.extension, "xh-resilience");
  assert.equal(typeof schema.title, "string");
  assert.ok(schema.title.length > 0);
  assert.equal(typeof schema.description, "string");
  assert.equal(schema.version, 1);
  assert.equal(schema.writtenAt, start);
  assert.deepEqual(schema.items.map((item: any) => item.key), [
    "coalesceSeconds",
    "stallBaseMinutes",
    "stallGapFactor",
    "stallProcessCheck",
    "stallEscalate",
    "maxAutoTurns",
    "resumeAttempts",
  ]);
  for (const item of schema.items) {
    assert.equal(item.applies, "next_turn");
    assert.equal(typeof item.label, "string");
    assert.ok(item.label.length > 0);
    assert.equal(typeof item.help, "string");
    assert.ok(/[\u4e00-\u9fff]/.test(item.label), "label 中文: " + item.key);
    assert.ok(/[\u4e00-\u9fff]/.test(item.help), "help 中文: " + item.key);
    assert.ok(["number", "boolean", "enum", "model"].includes(item.type));
  }
  const byKey: any = {};
  for (const item of schema.items) byKey[item.key] = item;
  assert.deepEqual([byKey.coalesceSeconds.type, byKey.coalesceSeconds.default, byKey.coalesceSeconds.min, byKey.coalesceSeconds.max], ["number", 5, 1, 15]);
  assert.deepEqual([byKey.stallBaseMinutes.type, byKey.stallBaseMinutes.default, byKey.stallBaseMinutes.min, byKey.stallBaseMinutes.max], ["number", 10, 0, 1440]);
  assert.deepEqual([byKey.stallGapFactor.type, byKey.stallGapFactor.default, byKey.stallGapFactor.min, byKey.stallGapFactor.max], ["number", 3, 1, 10]);
  assert.deepEqual([byKey.stallProcessCheck.type, byKey.stallProcessCheck.default], ["boolean", true]);
  assert.deepEqual([byKey.stallEscalate.type, byKey.stallEscalate.default], ["boolean", true]);
  assert.deepEqual([byKey.maxAutoTurns.type, byKey.maxAutoTurns.default, byKey.maxAutoTurns.min, byKey.maxAutoTurns.max], ["number", 6, 1, 50]);
  assert.deepEqual([byKey.resumeAttempts.type, byKey.resumeAttempts.default, byKey.resumeAttempts.min, byKey.resumeAttempts.max], ["number", 3, 0, 10]);
  assert.deepEqual(schema.effective, {
    coalesceSeconds: { value: 5, source: "default" },
    stallBaseMinutes: { value: 10, source: "default" },
    stallGapFactor: { value: 3, source: "default" },
    stallProcessCheck: { value: true, source: "default" },
    stallEscalate: { value: true, source: "default" },
    maxAutoTurns: { value: 6, source: "default" },
    resumeAttempts: { value: 3, source: "default" },
  });
  // session_start rewrites schema with fresh writtenAt.
  clock.advance(5000);
  return startSession(fake, ctx).then(() => {
    assert.equal(readSchema(root).writtenAt, start + 5000);
    const files = fs.readdirSync(path.join(root, "xh-config")).sort();
    assert.deepEqual(files, ["xh-resilience.schema.json"], "只有说明文件，无残留 tmp");
  });
});

test("配置2：环境变量继续生效（含 XH_BG_COALESCE_MS 毫秒换算与其余新变量）", () => {
  const { root } = setup({
    env: {
      XH_BG_STALL_MINUTES: "30",
      XH_BG_COALESCE_MS: "2500",
      XH_BG_STALL_GAP_FACTOR: "2",
      XH_BG_STALL_PROCESS_CHECK: "off",
      XH_BG_STALL_ESCALATE: "0",
      XH_MAX_AUTO_TURNS: "4",
      XH_RESUME_ATTEMPTS: "2",
    },
  });
  const schema = readSchema(root);
  assert.deepEqual(schema.effective, {
    coalesceSeconds: { value: 2.5, source: "env" },
    stallBaseMinutes: { value: 30, source: "env" },
    stallGapFactor: { value: 2, source: "env" },
    stallProcessCheck: { value: false, source: "env" },
    stallEscalate: { value: false, source: "env" },
    maxAutoTurns: { value: 4, source: "env" },
    resumeAttempts: { value: 2, source: "env" },
  });
});

test("配置3：用户值文件优先于环境变量；before_agent_start 重读到新值并在下一轮生效；schema 同步重写", async () => {
  const start = 1_800_000_000_000;
  const root = newRoot();
  writeUserConfig(root, { stallBaseMinutes: 30, coalesceSeconds: 10, maxAutoTurns: 2 }, start);
  const { clock, fake, ctx, root: r } = setup({
    piAgentRoot: root,
    start,
    env: { XH_BG_STALL_MINUTES: "20", XH_BG_COALESCE_MS: "3000", XH_MAX_AUTO_TURNS: "5" },
  });
  let schema = readSchema(root);
  assert.deepEqual(schema.effective.stallBaseMinutes, { value: 30, source: "file" });
  assert.deepEqual(schema.effective.coalesceSeconds, { value: 10, source: "file" });
  assert.deepEqual(schema.effective.maxAutoTurns, { value: 2, source: "file" });
  assert.deepEqual(schema.effective.stallGapFactor, { value: 3, source: "default" });
  await startSession(fake, ctx);
  assert.equal(readState(root).maxAutoTurns, 2, "状态文件用实际生效值");
  await emitRunningToolResult(fake, ctx, { taskId: "t-slow", name: "慢任务" });
  clock.advance(300_000); // 5 minutes silent, old value was 30 minutes
  assert.equal(wakeMessages(fake).length, 0);
  // Rewrite user file (new mtime): next turn start re-reads and applies.
  writeUserConfig(root, { stallBaseMinutes: 1, maxAutoTurns: 1 }, start + 300_001);
  await fake.emit("before_agent_start", { type: "before_agent_start", messageType: "user", prompt: "继续" }, ctx);
  schema = readSchema(root);
  assert.deepEqual(schema.effective.stallBaseMinutes, { value: 1, source: "file" });
  assert.deepEqual(schema.effective.maxAutoTurns, { value: 1, source: "file" });
  assert.deepEqual(schema.effective.coalesceSeconds, { value: 3, source: "env" }, "被删掉的项回退到环境变量");
  assert.equal(schema.writtenAt, clock.nowMs);
  assert.equal(readState(root).maxAutoTurns, 1);
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  clock.advance(30_000); // watchdog tick now uses 1 minute threshold
  assert.equal(wakeMessages(fake).length, 1, "改完下一轮生效");
  assert.equal(wakeMessages(fake)[0].message.details.stalls[0].thresholdMs, 60_000);
  assert.equal(readState(root).maxAutoTurns, 1);
});

test("配置4：只在用户值文件 mtime 变了才重读；agent_settled 也会触发重读", async () => {
  const start = 1_800_000_000_000;
  const root = newRoot();
  const file = writeUserConfig(root, { stallBaseMinutes: 30 }, start);
  const { fake, ctx, root: r, clock } = setup({ piAgentRoot: root, start });
  assert.deepEqual(readSchema(root).effective.stallBaseMinutes, { value: 30, source: "file" });
  // Change content, restore the same mtime: must not be re-read.
  fs.writeFileSync(file, JSON.stringify({ values: { stallBaseMinutes: 12 }, updatedAt: 0 }, null, 2) + "\n", "utf8");
  fs.utimesSync(file, new Date(start), new Date(start));
  await fake.emit("before_agent_start", { type: "before_agent_start", messageType: "user", prompt: "hi" }, ctx);
  assert.deepEqual(readSchema(root).effective.stallBaseMinutes, { value: 30, source: "file" }, "mtime 未变不重读");
  // New mtime: agent_settled re-reads.
  clock.advance(1000);
  fs.utimesSync(file, new Date(start + 1000), new Date(start + 1000));
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  assert.deepEqual(readSchema(root).effective.stallBaseMinutes, { value: 12, source: "file" });
  assert.equal(readSchema(root).writtenAt, start + 1000);
});

test("配置5：用户值越界/类型不对忽略该项、回退环境变量或默认，并写日志", () => {
  const start = 1_800_000_000_000;
  const root = newRoot();
  writeUserConfig(
    root,
    {
      coalesceSeconds: "ten",
      stallBaseMinutes: 99999,
      stallGapFactor: 0,
      stallProcessCheck: "yes",
      stallEscalate: 1,
      maxAutoTurns: 100,
      resumeAttempts: -1,
      unknownKey: 1,
    },
    start,
  );
  const { logs } = setup({
    piAgentRoot: root,
    start,
    env: { XH_BG_STALL_MINUTES: "25", XH_BG_COALESCE_MS: "3000", XH_MAX_AUTO_TURNS: "7" },
  });
  assert.deepEqual(readSchema(root).effective, {
    coalesceSeconds: { value: 3, source: "env" },
    stallBaseMinutes: { value: 25, source: "env" },
    stallGapFactor: { value: 3, source: "default" },
    stallProcessCheck: { value: true, source: "default" },
    stallEscalate: { value: true, source: "default" },
    maxAutoTurns: { value: 7, source: "env" },
    resumeAttempts: { value: 3, source: "default" },
  });
  for (const key of ["coalesceSeconds", "stallBaseMinutes", "stallGapFactor", "stallProcessCheck", "stallEscalate", "maxAutoTurns", "resumeAttempts"]) {
    assert.ok(logs.some((line) => line.includes(key)), "应记录无效配置项: " + key);
  }
});

test("配置6：用户值文件损坏不报错，按环境变量与默认值；之后修好且 mtime 变化可恢复", async () => {
  const start = 1_800_000_000_000;
  const root = newRoot();
  const file = userConfigFile(root);
  fs.mkdirSync(path.dirname(file), { recursive: true });
  fs.writeFileSync(file, "{ this is not json", "utf8");
  fs.utimesSync(file, new Date(start), new Date(start));
  const { root: r, logs, fake, ctx, clock } = setup({ piAgentRoot: root, start, env: { XH_BG_STALL_MINUTES: "12" } });
  const schema = readSchema(root);
  assert.deepEqual(schema.effective.stallBaseMinutes, { value: 12, source: "env" });
  assert.deepEqual(schema.effective.coalesceSeconds, { value: 5, source: "default" });
  assert.ok(logs.some((line) => line.includes("损坏") || line.includes("无法解析") || line.includes("格式")));
  fs.writeFileSync(file, JSON.stringify({ values: { stallBaseMinutes: 7 }, updatedAt: 0 }, null, 2) + "\n", "utf8");
  fs.utimesSync(file, new Date(start + 100), new Date(start + 100));
  clock.advance(100);
  await fake.emit("before_agent_start", { type: "before_agent_start", messageType: "user", prompt: "hi" }, ctx);
  assert.deepEqual(readSchema(root).effective.stallBaseMinutes, { value: 7, source: "file" });
});

test("配置7：XH_BG_COALESCE=off 时即使有用户值文件，合并窗口也视为关闭", async () => {
  const start = 1_800_000_000_000;
  const root = newRoot();
  writeUserConfig(root, { coalesceSeconds: 10 }, start);
  const { fake, ctx, clock } = setup({
    piAgentRoot: root,
    start,
    env: { XH_BG_COALESCE: "off" },
  });
  assert.deepEqual(readSchema(root).effective.coalesceSeconds, { value: 10, source: "file" });
  await startSession(fake, ctx);
  const input = bgRunInput("build");
  await fake.emit("tool_call", { type: "tool_call", toolName: "bg_run", toolCallId: "c-off", input }, ctx);
  assert.equal(input.triggerOnCompletion, undefined);
  await emitBgRunResult(fake, ctx, { callId: "c-off", taskId: "t-off", name: "build", input });
  fake.emitTerminal(terminalPayload("t-off", "completed", "build"));
  clock.advance(60_000);
  assert.equal(wakeMessages(fake).length, 0);
});

// ---------------------------------------------------------------------------
// Tool xh_bg_expect_quiet
// ---------------------------------------------------------------------------

test("xh_bg_expect_quiet：注册工具；参数越界、任务不存在、任务已结束都返回错误文字不抛异常", async () => {
  const { fake, ctx, clock } = setup();
  await startSession(fake, ctx);
  const tool = fake.tools.get("xh_bg_expect_quiet");
  assert.ok(tool, "工具已注册");
  assert.equal(tool.parameters.required.includes("taskId"), true);
  assert.equal(tool.parameters.required.includes("minutes"), true);
  const run = (params: any) => tool.execute("call-1", params, undefined, undefined, ctx);
  for (const bad of [0, 1441, -5, "10", NaN, undefined, null]) {
    const res = await run({ taskId: "t1", minutes: bad });
    assert.equal(res.details.ok, false);
    assert.match(res.content[0].text, /错误/);
    assert.match(res.content[0].text, /minutes/);
  }
  for (const badTask of ["", "   ", 123, undefined]) {
    const res = await run({ taskId: badTask, minutes: 5 });
    assert.equal(res.details.ok, false);
    assert.match(res.content[0].text, /错误/);
  }
  const missing = await run({ taskId: "no-such-task", minutes: 5 });
  assert.equal(missing.details.ok, false);
  assert.match(missing.content[0].text, /不存在或已结束/);
  await emitRunningToolResult(fake, ctx, { taskId: "t-end", name: "已结束任务" });
  fake.emitTerminal(terminalPayload("t-end", "completed", "已结束任务"));
  const ended = await run({ taskId: "t-end", minutes: 5 });
  assert.equal(ended.details.ok, false);
  assert.match(ended.content[0].text, /不存在或已结束/);
  assert.equal(tool.parameters.properties.minutes.minimum, 1);
  assert.equal(tool.parameters.properties.minutes.maximum, 1440);
  clock.advance(1000);
});

// ---------------------------------------------------------------------------
// Layered silence judgment (Batch 7 section 8)
// ---------------------------------------------------------------------------

test("静默分层1：任务声明优先——声明 3 分钟就按 3 分钟，不看默认阈值", async () => {
  const { fake, ctx, clock, root } = setup({ env: { XH_BG_STALL_MINUTES: "1" } });
  await startSession(fake, ctx);
  await emitRunningToolResult(fake, ctx, { taskId: "t-q", name: "安静任务" });
  const tool = fake.tools.get("xh_bg_expect_quiet");
  const res = await tool.execute("call-q", { taskId: "t-q", minutes: 3 }, undefined, undefined, ctx);
  assert.equal(res.details.ok, true);
  assert.match(res.content[0].text, /已声明/);
  clock.advance(120_000);
  assert.equal(wakeMessages(fake).length, 0, "超过默认 1 分钟但仍在声明的 3 分钟内");
  clock.advance(60_000);
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  const stall = wakes[0].message.details.stalls[0];
  assert.equal(stall.taskId, "t-q");
  assert.equal(stall.thresholdMs, 180_000);
  assert.equal(stall.silentMs, 180_000);
  assert.equal(stall.minutes, 3);
  assert.equal(readState(root).queueLength, 0);
});

test("静默分层2：没声明时按任务节奏放宽：max(默认, 最长输出间隔 × stallGapFactor)", async () => {
  let st: any = { size: 10, mtimeMs: 1 };
  const { fake, ctx, clock } = setup({ env: { XH_BG_STALL_MINUTES: "1" }, statFile: () => st });
  await startSession(fake, ctx);
  await emitRunningToolResult(fake, ctx, { taskId: "t-r", name: "节奏任务" });
  clock.advance(30_000); // t30 unchanged
  st = { size: 20, mtimeMs: 2 };
  clock.advance(30_000); // t60 first observed output (baseline, no interval yet)
  assert.equal(wakeMessages(fake).length, 0);
  st = { size: 30, mtimeMs: 3 };
  clock.advance(30_000); // t90 second observed output -> gap 30 s -> threshold max(60, 30*3)=90 s
  clock.advance(30_000); // t120 silent 30 s
  assert.equal(wakeMessages(fake).length, 0);
  clock.advance(30_000); // t150 silent 60 s < 90 s -> not yet
  assert.equal(wakeMessages(fake).length, 0, "按节奏放宽到 90 秒，60 秒不报");
  clock.advance(30_000); // t180 silent 90 s -> report
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.equal(wakes[0].message.details.stalls[0].taskId, "t-r");
  assert.equal(wakes[0].message.details.stalls[0].thresholdMs, 90_000);
  assert.equal(wakes[0].message.details.stalls[0].silentMs, 90_000);
});

test("静默分层2b：有声明时覆盖按节奏学到的阈值", async () => {
  let st: any = { size: 10, mtimeMs: 1 };
  const { fake, ctx, clock } = setup({ env: { XH_BG_STALL_MINUTES: "1" }, statFile: () => st });
  await startSession(fake, ctx);
  await emitRunningToolResult(fake, ctx, { taskId: "t-r2", name: "节奏任务2" });
  clock.advance(30_000);
  st = { size: 20, mtimeMs: 2 };
  clock.advance(30_000); // t60 first output baseline
  st = { size: 30, mtimeMs: 3 };
  clock.advance(30_000); // t90 second output gap 30s -> learned threshold 90s
  const tool = fake.tools.get("xh_bg_expect_quiet");
  const res = await tool.execute("call-q2", { taskId: "t-r2", minutes: 1 }, undefined, undefined, ctx);
  assert.equal(res.details.ok, true);
  clock.advance(30_000); // t120 silent 30 s
  assert.equal(wakeMessages(fake).length, 0);
  clock.advance(30_000); // t150 silent 60 s -> declared 1 min wins over learned 90 s
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.equal(wakes[0].message.details.stalls[0].thresholdMs, 60_000);
});

test("静默分层3：进程仍在干活（CPU 增长 > 0.5 秒）不上报并重新计时；阈值边界 0.5 秒不算增长", async () => {
  const calls: number[] = [];
  const samples = [
    { cpuSeconds: 1.0, readBytes: 100, writeBytes: 50 },
    { cpuSeconds: 1.6, readBytes: 100, writeBytes: 50 }, // +0.6 s CPU -> active
    { cpuSeconds: 2.0, readBytes: 100, writeBytes: 50 },
    { cpuSeconds: 2.5, readBytes: 100, writeBytes: 50 }, // +0.5 s exactly, no IO -> idle -> report
  ];
  const { fake, ctx, clock } = setup({
    env: { XH_BG_STALL_MINUTES: "1" },
    queryProcessTree: (pid: number) => {
      calls.push(pid);
      return samples[Math.min(calls.length - 1, samples.length - 1)];
    },
  });
  await startSession(fake, ctx);
  await emitRunningToolResult(fake, ctx, { taskId: "t-p", name: "干活任务", pid: 4242 });
  clock.advance(60_000);
  await flushAsync();
  assert.equal(calls.length, 1, "达到阈值先查第一次");
  assert.equal(wakeMessages(fake).length, 0, "已进入进程检查，不立即上报");
  clock.advance(30_000); // one check period later
  await flushAsync();
  assert.equal(calls.length, 2, "隔 30 秒查第二次");
  assert.equal(wakeMessages(fake).length, 0, "CPU 仍在增长：不上报");
  clock.advance(30_000); // t120: silence restarted at t90 -> 30 s
  await flushAsync();
  assert.equal(wakeMessages(fake).length, 0, "静默计时已从现在重新开始");
  assert.equal(calls.length, 2, "平时不查进程");
  clock.advance(30_000); // t150: silence 60 s -> probe again
  await flushAsync();
  assert.equal(calls.length, 3);
  assert.equal(wakeMessages(fake).length, 0);
  clock.advance(30_000); // t180: second sample delta exactly 0.5 s -> not > 0.5 -> report
  await flushAsync();
  assert.equal(calls.length, 4);
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.equal(wakes[0].message.details.stalls[0].taskId, "t-p");
  assert.equal(wakes[0].message.details.stalls[0].silentMs, 60_000);
  assert.deepEqual(calls, [4242, 4242, 4242, 4242]);
});

test("静默分层3b：读写字节有增加也算仍在干活，不上报", async () => {
  const samples = [
    { cpuSeconds: 1.0, readBytes: 100, writeBytes: 50 },
    { cpuSeconds: 1.01, readBytes: 101, writeBytes: 50 }, // only read bytes +1
  ];
  let call = 0;
  const { fake, ctx, clock } = setup({
    env: { XH_BG_STALL_MINUTES: "1" },
    queryProcessTree: () => samples[Math.min(call++, samples.length - 1)],
  });
  await startSession(fake, ctx);
  await emitRunningToolResult(fake, ctx, { taskId: "t-io", name: "写文件任务", pid: 5150 });
  clock.advance(60_000);
  await flushAsync();
  clock.advance(30_000);
  await flushAsync();
  assert.equal(call, 2);
  assert.equal(wakeMessages(fake).length, 0, "读写字节增加：判为仍在干活");
  clock.advance(30_000);
  await flushAsync();
  assert.equal(wakeMessages(fake).length, 0, "重新计时中");
});

test("静默分层3c：取不到进程号 / 查询失败 / 超时 5 秒都跳过这一层照常上报", async () => {
  // No pid: never calls the query.
  {
    let calls = 0;
    const { fake, ctx, clock } = setup({
      env: { XH_BG_STALL_MINUTES: "1" },
      queryProcessTree: () => {
        calls += 1;
        return { cpuSeconds: 1, readBytes: 1, writeBytes: 1 };
      },
    });
    await startSession(fake, ctx);
    await emitRunningToolResult(fake, ctx, { taskId: "t-nopid", name: "无进程号" });
    clock.advance(60_000);
    await flushAsync();
    assert.equal(calls, 0);
    assert.equal(wakeMessages(fake).length, 1);
  }
  // Query returns null (failure) -> skip layer, report at threshold.
  {
    let calls = 0;
    const { fake, ctx, clock } = setup({
      env: { XH_BG_STALL_MINUTES: "1" },
      queryProcessTree: () => {
        calls += 1;
        return null;
      },
    });
    await startSession(fake, ctx);
    await emitRunningToolResult(fake, ctx, { taskId: "t-null", name: "查询失败", pid: 111 });
    clock.advance(60_000);
    await flushAsync();
    assert.equal(calls, 1);
    assert.equal(wakeMessages(fake).length, 1);
  }
  // Query throws -> skip layer, report.
  {
    const { fake, ctx, clock } = setup({
      env: { XH_BG_STALL_MINUTES: "1" },
      queryProcessTree: () => {
        throw new Error("injected query failure");
      },
    });
    await startSession(fake, ctx);
    await emitRunningToolResult(fake, ctx, { taskId: "t-throw", name: "查询抛错", pid: 112 });
    clock.advance(60_000);
    await flushAsync();
    assert.equal(wakeMessages(fake).length, 1);
  }
  // Query never resolves -> 5 s timeout -> skip layer, report.
  {
    let calls = 0;
    const { fake, ctx, clock } = setup({
      env: { XH_BG_STALL_MINUTES: "1" },
      queryProcessTree: () => {
        calls += 1;
        return new Promise(() => {});
      },
    });
    await startSession(fake, ctx);
    await emitRunningToolResult(fake, ctx, { taskId: "t-hang", name: "查询超时", pid: 113 });
    clock.advance(60_000);
    await flushAsync();
    assert.equal(calls, 1);
    assert.equal(wakeMessages(fake).length, 0, "等待查询结果");
    clock.advance(4_999);
    await flushAsync();
    assert.equal(wakeMessages(fake).length, 0, "未到 5 秒");
    clock.advance(1);
    await flushAsync();
    assert.equal(wakeMessages(fake).length, 1, "超时后跳过进程层，照常上报");
    assert.equal(wakeMessages(fake)[0].message.details.stalls[0].taskId, "t-hang");
  }
});

test("静默分层4：stallBaseMinutes=0 关闭看门狗（不建计时器、不报）；进程树汇总函数只统计根进程及子进程", async () => {
  const { fake, ctx, clock, root } = setup({ env: { XH_BG_STALL_MINUTES: "0" } });
  await startSession(fake, ctx);
  await emitRunningToolResult(fake, ctx, { taskId: "t-off", name: "关闭看门狗", pid: 999 });
  assert.equal(clock.intervalCount, 0, "阈值 0：不创建看门狗计时器");
  clock.advance(3_600_000);
  assert.equal(fake.messages.length, 0);
  assert.equal(readSchema(root).effective.stallBaseMinutes.value, 0);
  assert.equal(readSchema(root).effective.stallBaseMinutes.source, "env");
  const sample = summarizeProcessTree(
    [
      { ProcessId: 10, ParentProcessId: 1, KernelModeTime: 10_000_000, UserModeTime: 5_000_000, ReadTransferCount: 100, WriteTransferCount: 20 },
      { ProcessId: 11, ParentProcessId: 10, KernelModeTime: 5_000_000, UserModeTime: 0, ReadTransferCount: 7, WriteTransferCount: 3 },
      { ProcessId: 12, ParentProcessId: 11, KernelModeTime: 0, UserModeTime: 0, ReadTransferCount: 1, WriteTransferCount: 1 },
      { ProcessId: 99, ParentProcessId: 1, KernelModeTime: 999_000_000, UserModeTime: 999_000_000, ReadTransferCount: 999, WriteTransferCount: 999 },
    ],
    10,
  );
  assert.ok(sample);
  assert.ok(Math.abs(sample.cpuSeconds - 2.0) < 1e-9);
  assert.equal(sample.readBytes, 108);
  assert.equal(sample.writeBytes, 24);
  assert.equal(summarizeProcessTree([{ ProcessId: 99, ParentProcessId: 1 }], 10), null);
});

test("静默分层4b：stallEscalate 关时第二段静默照旧唤醒模型，不产生 task_stuck 告警", async () => {
  let st: any = { size: 10, mtimeMs: 1 };
  const { fake, ctx, clock, root } = setup({
    env: { XH_BG_STALL_MINUTES: "1", XH_BG_STALL_ESCALATE: "off" },
    statFile: () => st,
  });
  await startSession(fake, ctx);
  await emitRunningToolResult(fake, ctx, { taskId: "t-e", name: "第二段照旧" });
  clock.advance(60_000);
  assert.equal(wakeMessages(fake).length, 1);
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  st = { size: 20, mtimeMs: 2 };
  clock.advance(30_000); // observe first output baseline
  clock.advance(30_000); // silent 30 s
  clock.advance(30_000); // silent 60 s -> second segment
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 2, "第二段静默仍唤醒模型");
  assert.equal(wakes[1].message.details.stalls[0].taskId, "t-e");
  assert.equal(readState(root).alerts.length, 0);
});

// ---------------------------------------------------------------------------
// Batch 8: restore pending queue and resend within one check period
// ---------------------------------------------------------------------------

test("第八批恢复1：有未读结束通知时重启，空闲恢复后一个检查周期内补发一次并计入自动轮次", async () => {
  const start = 1_800_000_000_000;
  const root = newRoot();
  const branch: any[] = [];
  pushBgRun(
    branch,
    { id: "t-done", name: "已完成任务", outputPath: ".pi\\tasks\\t-done.output", status: "running", isAgent: false, triggerOnCompletion: false },
    start - 50_000,
  );
  pushNotification(branch, { id: "t-done", name: "已完成任务", status: "completed" }, start - 40_000);
  const { clock, fake, ctx } = setup({ piAgentRoot: root, start, branch });
  await fake.emit("session_start", { type: "session_start", reason: "resume" }, ctx);
  assert.equal(fake.messages.length, 0, "恢复本身不立刻发，等下一个检查周期");
  assert.equal(clock.timeoutCount, 1, "安排 30 秒内的补发检查");
  let state = readState(root);
  assert.equal(state.queueLength, 1);
  assert.equal(state.finalSettled, false);
  assert.equal(state.pending.length, 1);
  assert.deepEqual(Object.keys(state.pending[0]), ["kind", "taskId", "taskName", "status", "at"]);
  assert.deepEqual(state.pending[0], {
    kind: "terminal",
    taskId: "t-done",
    taskName: "已完成任务",
    status: "completed",
    at: start - 40_000,
  });
  clock.advance(29_999);
  await flushAsync();
  assert.equal(fake.messages.length, 0, "未到检查周期不发");
  clock.advance(1);
  await flushAsync();
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1, "一个检查周期内补发一次");
  assert.equal(fake.messages.length, 1, "只发一条");
  assert.equal(wakes[0].options.triggerTurn, true);
  assert.equal(wakes[0].options.deliverAs, "followUp");
  const content = wakes[0].message.content as string;
  assert.ok(content.startsWith("[XH_BG_WAKE]"));
  assert.ok(content.includes("已完成任务 (completed)"));
  assert.deepEqual(wakes[0].message.details.tasks, [{ id: "t-done", name: "已完成任务", status: "completed" }]);
  assert.deepEqual(wakes[0].message.details.stalls, []);
  state = readState(root);
  assert.equal(state.autoTurns, 1, "补发计入连续自动轮次");
  assert.equal(state.queueLength, 0);
  assert.deepEqual(state.pending, []);
  assert.equal(state.paused, null);
  assert.equal(state.finalSettled, false, "刚补发尚未落定");
  assert.equal(clock.timeoutCount, 0);
  await fake.emit("agent_start", { type: "agent_start" }, ctx);
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  assert.equal(readState(root).finalSettled, true);
  clock.advance(600_000);
  await flushAsync();
  assert.equal(wakeMessages(fake).length, 1, "只补发一次");
});

test("第八批恢复2：已读过的通知、已发过唤醒的任务不补发；没有待处理事件不安排检查", async () => {
  const start = 1_800_000_000_000;
  const root = newRoot();
  const branch: any[] = [];
  pushBgRun(branch, { id: "t-read", name: "已读任务", outputPath: ".pi\\tasks\\t-read.output", status: "running", isAgent: false, triggerOnCompletion: false }, start - 50_000);
  pushNotification(branch, { id: "t-read", name: "已读任务", status: "completed" }, start - 40_000);
  pushAssistant(branch, { stopReason: "stop" }, start - 39_000);
  pushBgRun(branch, { id: "t-woken", name: "已唤醒任务", outputPath: ".pi\\tasks\\t-woken.output", status: "running", isAgent: false, triggerOnCompletion: false }, start - 38_000);
  pushNotification(branch, { id: "t-woken", name: "已唤醒任务", status: "completed" }, start - 37_000);
  pushCustomMessage(
    branch,
    "xh_bg_wake",
    "[XH_BG_WAKE] 1 background task finished: 已唤醒任务 (completed). See the notifications above.",
    { tasks: [{ id: "t-woken", name: "已唤醒任务", status: "completed" }], coalescedMs: 0 },
    start - 36_000,
  );
  const { clock, fake, ctx } = setup({ piAgentRoot: root, start, branch });
  await fake.emit("session_start", { type: "session_start", reason: "resume" }, ctx);
  const state = readState(root);
  assert.equal(state.queueLength, 0, "已读过与已唤醒的都不进队列");
  assert.deepEqual(state.pending, []);
  assert.equal(clock.timeoutCount, 0, "队列为空不安排补发检查");
  clock.advance(120_000);
  await flushAsync();
  assert.equal(fake.messages.length, 0, "已读过的不补发");
  assert.equal(wakeMessages(fake).length, 0);
});

test("第八批恢复3：恢复后有未读事件但 ask_user 挂起，不补发并保持队列", async () => {
  const start = 1_800_000_000_000;
  const root = newRoot();
  const branch: any[] = [];
  pushBgRun(branch, { id: "t-ask", name: "等回答任务", outputPath: ".pi\\tasks\\t-ask.output", status: "running", isAgent: false, triggerOnCompletion: false }, start - 50_000);
  pushNotification(branch, { id: "t-ask", name: "等回答任务", status: "completed" }, start - 40_000);
  pushAsk(branch, start - 30_000);
  const { clock, fake, ctx } = setup({ piAgentRoot: root, start, branch });
  await fake.emit("session_start", { type: "session_start", reason: "resume" }, ctx);
  let state = readState(root);
  assert.equal(state.queueLength, 1);
  assert.equal(state.pending.length, 1);
  assert.equal(state.paused, "ask");
  assert.equal(clock.timeoutCount, 1);
  clock.advance(30_000);
  await flushAsync();
  assert.equal(wakeMessages(fake).length, 0, "等回答时不补发");
  assert.equal(fake.messages.length, 0);
  state = readState(root);
  assert.equal(state.queueLength, 1, "继续攒着");
  assert.equal(state.pending.length, 1);
  assert.equal(state.paused, "ask");
  assert.equal(clock.timeoutCount, 0);
  clock.advance(120_000);
  await flushAsync();
  assert.equal(fake.messages.length, 0);
});

test("第八批恢复4a：旧格式状态文件（没有 pending）可读；autoTurns、lastSettledAt 与未解决告警恢复，已解决告警不恢复", async () => {
  const start = 1_800_000_000_000;
  const root = newRoot();
  writeStateFile(root, {
    sessionId: "sess-1",
    queueLength: 0,
    paused: null,
    autoTurns: 2,
    maxAutoTurns: 6,
    runningBgTasks: 0,
    finalSettled: true,
    lastSettledAt: start - 1234,
    alerts: [
      {
        id: "stuck-old",
        kind: "task_stuck",
        taskId: "t-stuck",
        taskName: "老任务",
        text: "任务 老任务（t-stuck）可能卡死，要不要停掉",
        createdAt: start - 5000,
        resolved: false,
      },
      {
        id: "resolved-old",
        kind: "budget_paused",
        taskId: null,
        taskName: null,
        text: "自动唤醒已连续 6 轮，已暂停，等你看一下",
        createdAt: start - 9000,
        resolved: true,
      },
    ],
    updatedAt: start - 1000,
  });
  const { clock, fake, ctx } = setup({ piAgentRoot: root, start });
  await fake.emit("session_start", { type: "session_start", reason: "resume" }, ctx);
  const state = readState(root);
  assert.equal(state.autoTurns, 2, "旧格式也能读 autoTurns");
  assert.equal(state.lastSettledAt, start - 1234);
  assert.equal(state.alerts.length, 1, "只恢复未解决告警");
  assert.deepEqual(state.alerts[0], {
    id: "stuck-old",
    kind: "task_stuck",
    taskId: "t-stuck",
    taskName: "老任务",
    text: "任务 老任务（t-stuck）可能卡死，要不要停掉",
    createdAt: start - 5000,
    resolved: false,
  });
  assert.equal(state.resolved, undefined);
  assert.deepEqual(state.pending, [], "没有 pending 字段按空队列处理");
  assert.equal(state.queueLength, 0);
  assert.equal(state.paused, null);
  assert.equal(clock.timeoutCount, 0);
  clock.advance(60_000);
  await flushAsync();
  assert.equal(fake.messages.length, 0);
});

test("第八批恢复4b：恢复的 autoTurns 已达上限且有未解决预算告警：不补发，paused=budget", async () => {
  const start = 1_800_000_000_000;
  const root = newRoot();
  writeStateFile(root, {
    sessionId: "sess-1",
    queueLength: 1,
    paused: "budget",
    autoTurns: 6,
    maxAutoTurns: 6,
    runningBgTasks: 0,
    finalSettled: false,
    lastSettledAt: start - 7000,
    alerts: [
      {
        id: "budget-old",
        kind: "budget_paused",
        taskId: null,
        taskName: null,
        text: "自动唤醒已连续 6 轮，已暂停，等你看一下",
        createdAt: start - 6000,
        resolved: false,
      },
    ],
    pending: [{ kind: "terminal", taskId: "t-old", taskName: "旧任务", status: "failed", at: start - 2000 }],
    updatedAt: start - 500,
  });
  const { clock, fake, ctx } = setup({ piAgentRoot: root, start });
  await fake.emit("session_start", { type: "session_start", reason: "resume" }, ctx);
  let state = readState(root);
  assert.equal(state.autoTurns, 6);
  assert.equal(state.paused, "budget");
  assert.equal(state.queueLength, 1);
  assert.equal(state.pending.length, 1);
  assert.equal(state.alerts.length, 1);
  assert.equal(state.alerts[0].id, "budget-old");
  assert.equal(clock.timeoutCount, 1);
  clock.advance(30_000);
  await flushAsync();
  assert.equal(wakeMessages(fake).length, 0, "已达上限不补发");
  assert.equal(fake.messages.length, 0);
  state = readState(root);
  assert.equal(state.queueLength, 1, "不满足条件继续攒");
  assert.equal(state.pending.length, 1);
  assert.equal(state.paused, "budget");
  assert.equal(state.alerts.length, 1, "不重复添加预算告警");
  assert.equal(clock.timeoutCount, 0);
  clock.advance(60_000);
  await flushAsync();
  assert.equal(fake.messages.length, 0);
});

test("第八批恢复4c：恢复的 autoTurns 参与连续计数；补发后达到上限暂停，未解决告警保留到解决", async () => {
  const start = 1_800_000_000_000;
  const root = newRoot();
  writeStateFile(root, {
    sessionId: "sess-1",
    queueLength: 1,
    paused: null,
    autoTurns: 2,
    maxAutoTurns: 6,
    runningBgTasks: 0,
    finalSettled: false,
    lastSettledAt: start - 7000,
    alerts: [
      {
        id: "stuck-old",
        kind: "task_stuck",
        taskId: "t-stuck",
        taskName: "老任务",
        text: "任务 老任务（t-stuck）可能卡死，要不要停掉",
        createdAt: start - 6000,
        resolved: false,
      },
    ],
    pending: [{ kind: "terminal", taskId: "t-next", taskName: "下一任务", status: "completed", at: start - 2000 }],
    updatedAt: start - 500,
  });
  const { clock, fake, ctx } = setup({ piAgentRoot: root, start, userValues: { maxAutoTurns: 3 } });
  await fake.emit("session_start", { type: "session_start", reason: "resume" }, ctx);
  let state = readState(root);
  assert.equal(state.autoTurns, 2);
  assert.equal(state.maxAutoTurns, 3);
  assert.equal(state.alerts.length, 1);
  assert.equal(state.alerts[0].resolved, false);
  assert.equal(state.paused, null);
  clock.advance(30_000);
  await flushAsync();
  assert.equal(wakeMessages(fake).length, 1, "恢复后仍在空闲周期内补发");
  state = readState(root);
  assert.equal(state.autoTurns, 3, "2 + 补发 1 = 3 达到上限");
  assert.equal(state.paused, "budget");
  assert.equal(state.alerts.length, 2);
  const budget = state.alerts.find((a: any) => a.kind === "budget_paused");
  assert.ok(budget && budget.text.includes("3"));
  const stuck = state.alerts.find((a: any) => a.id === "stuck-old");
  assert.equal(stuck.resolved, false, "未解决的旧告警仍保留");
  await fake.emit("input", { type: "input", text: "我来了", source: "interactive" }, ctx);
  state = readState(root);
  assert.equal(state.autoTurns, 0);
  assert.equal(state.paused, null);
  const stuckAfter = state.alerts.find((a: any) => a.id === "stuck-old");
  const budgetAfter = state.alerts.find((a: any) => a.kind === "budget_paused");
  assert.equal(stuckAfter.resolved, false, "用户消息只解决预算告警，不解决 task_stuck");
  assert.equal(budgetAfter.resolved, true);
});

test("第八批恢复5：状态文件 pending 写入终态与 stall 队列，重启后从状态文件恢复补发并合并排序", async () => {
  const start = 1_800_000_000_000;
  const root = newRoot();
  const first = setup({ piAgentRoot: root, start, env: { XH_BG_STALL_MINUTES: "1" } });
  await startSession(first.fake, first.ctx);
  await startBgRun(first.fake, first.ctx, { callId: "c-a", taskId: "t-a", name: "任务A" });
  await startBgRun(first.fake, first.ctx, { callId: "c-b", taskId: "t-b", name: "任务B" });
  await emitRunningToolResult(first.fake, first.ctx, { taskId: "t-s", name: "疑似卡住任务" });
  first.idle.value = false;
  first.fake.emitTerminal(terminalPayload("t-a", "completed", "任务A"));
  first.fake.emitTerminal(terminalPayload("t-b", "failed", "任务B"));
  first.clock.advance(60_000);
  await flushAsync();
  let state = readState(root);
  assert.equal(state.queueLength, 3);
  assert.deepEqual(state.pending.map((item: any) => item.kind), ["terminal", "terminal", "stall"]);
  assert.deepEqual(state.pending[0], { kind: "terminal", taskId: "t-a", taskName: "任务A", status: "completed", at: start });
  assert.deepEqual(state.pending[1], { kind: "terminal", taskId: "t-b", taskName: "任务B", status: "failed", at: start });
  assert.deepEqual(state.pending[2], { kind: "stall", taskId: "t-s", taskName: "疑似卡住任务", status: "stalled:1", at: start + 60_000 });
  for (const item of state.pending) {
    assert.deepEqual(Object.keys(item), ["kind", "taskId", "taskName", "status", "at"]);
  }
  assert.equal(first.fake.messages.length, 0, "第一个进程里模型忙，队列未发");

  // "Restart": a fresh extension instance over the same piAgentRoot and session id, empty branch.
  const second = setup({ piAgentRoot: root, start: start + 60_000 });
  await second.fake.emit("session_start", { type: "session_start", reason: "resume" }, second.ctx);
  let restored = readState(root);
  assert.equal(restored.queueLength, 3, "pending 恢复进队列");
  assert.equal(restored.pending.length, 3);
  assert.equal(second.clock.timeoutCount, 1);
  assert.equal(second.fake.messages.length, 0, "恢复时不立刻发");
  second.clock.advance(30_000);
  await flushAsync();
  const wakes = wakeMessages(second.fake);
  assert.equal(wakes.length, 1);
  assert.equal(second.fake.messages.length, 1);
  const content = wakes[0].message.content as string;
  const iFailed = content.indexOf("任务B (failed)");
  const iStall = content.indexOf("疑似卡住任务 (no output for 1m, may be stuck)");
  const iDone = content.indexOf("任务A (completed)");
  assert.ok(iFailed >= 0 && iStall >= 0 && iDone >= 0, content);
  assert.ok(iFailed < iStall && iStall < iDone, "失败 → 疑似卡住 → 正常完成");
  assert.deepEqual(wakes[0].message.details.tasks, [
    { id: "t-b", name: "任务B", status: "failed" },
    { id: "t-a", name: "任务A", status: "completed" },
  ]);
  assert.deepEqual(wakes[0].message.details.stalls, [
    { taskId: "t-s", name: "疑似卡住任务", minutes: 1, silentMs: 60_000, thresholdMs: 60_000, outputPath: "" },
  ]);
  restored = readState(root);
  assert.equal(restored.autoTurns, 1);
  assert.equal(restored.queueLength, 0);
  assert.deepEqual(restored.pending, []);
});

test("第八批恢复6：重建时做发前复核：同任务以分支最新状态为准，状态文件里已读过的事件丢弃", async () => {
  const start = 1_800_000_000_000;
  const root = newRoot();
  const branch: any[] = [];
  pushNotification(branch, { id: "t2", name: "任务2", status: "completed" }, start - 5000);
  pushAssistant(branch, { stopReason: "stop" }, start - 4000); // t2 already read by the model
  pushBgRun(branch, { id: "t1", name: "任务1", outputPath: ".pi\\tasks\\t1.output", status: "running", isAgent: false, triggerOnCompletion: false }, start - 3000);
  pushNotification(branch, { id: "t1", name: "任务1", status: "failed" }, start - 1000); // unread latest for t1
  writeStateFile(root, {
    sessionId: "sess-1",
    queueLength: 2,
    paused: null,
    autoTurns: 0,
    maxAutoTurns: 6,
    runningBgTasks: 0,
    finalSettled: false,
    lastSettledAt: start - 6000,
    alerts: [],
    pending: [
      { kind: "terminal", taskId: "t1", taskName: "任务1", status: "completed", at: start - 2000 },
      { kind: "terminal", taskId: "t2", taskName: "任务2", status: "failed", at: start - 2500 },
    ],
    updatedAt: start - 500,
  });
  const { clock, fake, ctx } = setup({ piAgentRoot: root, start, branch });
  await fake.emit("session_start", { type: "session_start", reason: "resume" }, ctx);
  let state = readState(root);
  assert.equal(state.queueLength, 1, "t2 已读过被丢弃；t1 同任务只留最新");
  assert.deepEqual(state.pending, [
    { kind: "terminal", taskId: "t1", taskName: "任务1", status: "failed", at: start - 1000 },
  ]);
  clock.advance(30_000);
  await flushAsync();
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.equal(JSON.stringify(wakes[0].message.details.tasks), JSON.stringify([{ id: "t1", name: "任务1", status: "failed" }]));
  assert.equal((wakes[0].message.content as string).includes("任务2"), false);
});

test("第八批恢复7：恢复队列遇门禁进行中不补发；门禁走完后的边界正常发一次", async () => {
  const start = 1_800_000_000_000;
  const root = newRoot();
  const branch: any[] = [];
  pushBgRun(branch, { id: "t-g", name: "门禁任务", outputPath: ".pi\\tasks\\t-g.output", status: "running", isAgent: false, triggerOnCompletion: false }, start - 3000);
  pushNotification(branch, { id: "t-g", name: "门禁任务", status: "completed" }, start - 1000);
  pushCustomMessage(branch, "orch_settle_gate", "[SETTLE_GATE 1/6] open tasks remain", undefined, start - 500);
  const { clock, fake, ctx } = setup({ piAgentRoot: root, start, branch });
  await fake.emit("session_start", { type: "session_start", reason: "resume" }, ctx);
  let state = readState(root);
  assert.equal(state.queueLength, 1);
  assert.equal(state.paused, "gate");
  assert.equal(clock.timeoutCount, 1);
  clock.advance(30_000);
  await flushAsync();
  assert.equal(wakeMessages(fake).length, 0, "门禁中不补发");
  state = readState(root);
  assert.equal(state.queueLength, 1);
  assert.equal(state.pending.length, 1);
  assert.equal(state.paused, "gate");
  assert.equal(clock.timeoutCount, 0);
  pushCustomEntry(branch, "orch_task_state", { settleRetries: 0 }, clock.nowMs + 1);
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1, "门禁走完后发出一次");
  assert.deepEqual(wakes[0].message.details.tasks, [{ id: "t-g", name: "门禁任务", status: "completed" }]);
  state = readState(root);
  assert.equal(state.autoTurns, 1);
  assert.equal(state.paused, null);
  assert.equal(state.queueLength, 0);
  assert.deepEqual(state.pending, []);
});

test("第八批恢复8：自己的状态文件停了几天甚至超过 30 天，也先读回再清理", async () => {
  const start = 1_800_000_000_000;
  for (const age of [60 * 3_600_000, 40 * 24 * 3_600_000]) {
    const root = newRoot();
    writeStateFile(root, {
      sessionId: "sess-1",
      queueLength: 1,
      paused: "budget",
      autoTurns: 6,
      maxAutoTurns: 6,
      runningBgTasks: 0,
      finalSettled: false,
      lastSettledAt: start - age,
      alerts: [
        { id: "budget-old", kind: "budget_paused", taskId: null, taskName: null, text: "自动唤醒已暂停", createdAt: start - age, resolved: false },
      ],
      pending: [{ kind: "terminal", taskId: "t-old", taskName: "旧任务", status: "failed", at: start - age }],
      updatedAt: start - age,
    });
    const { fake, ctx } = setup({ piAgentRoot: root, start });
    await fake.emit("session_start", { type: "session_start", reason: "resume" }, ctx);
    const state = readState(root);
    assert.equal(state.autoTurns, 6);
    assert.equal(state.alerts.length, 1);
    assert.equal(state.pending.length, 1);
  }
});

// ---------------------------------------------------------------------------
// 后端审计 R1–R5、A1–A3
// ---------------------------------------------------------------------------

const T0 = 1_800_000_000_000;

async function settle(fake: any, ctx: any) {
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
}

/** 出错一次、等续跑发出、把续跑消息记进分支。 */
async function failAndResume(s: ReturnType<typeof setup>) {
  pushError(s.branch, "Connection error.", s.clock.nowMs);
  await settle(s.fake, s.ctx);
  s.clock.advance(120_000);
  const sent = resumeMessages(s.fake).at(-1).message;
  pushCustomMessage(s.branch, "xh_net_resume", sent.content, sent.details, s.clock.nowMs);
}

async function exhaustResumes(s: ReturnType<typeof setup>) {
  for (let i = 0; i < 3; i++) await failAndResume(s);
  pushError(s.branch, "Connection error.", s.clock.nowMs);
  await settle(s.fake, s.ctx);
}

const openAlerts = (root: string) => readState(root).alerts.filter((alert: any) => !alert.resolved);

test("R1 用户发新消息后续跑次数重新算；扩展代发的消息和续跑本身不清零", async () => {
  const s = setup();
  await startSession(s.fake, s.ctx);
  await exhaustResumes(s);
  assert.equal(resumeMessages(s.fake).length, 3);

  // 扩展代发：不清零。
  await s.fake.emit("input", { type: "input", text: "扩展代发", source: "extension" }, s.ctx);
  for (const entry of s.fake.entries) pushCustomEntry(s.branch, entry.customType, entry.data, s.clock.nowMs);
  pushUser(s.branch, "扩展代发", s.clock.nowMs);
  pushError(s.branch, "Connection error.", s.clock.nowMs);
  await settle(s.fake, s.ctx);
  s.clock.advance(500_000);
  assert.equal(resumeMessages(s.fake).length, 3);

  // 用户自己发：重新从第 1 次算。
  await s.fake.emit("input", { type: "input", text: "继续", source: "rpc" }, s.ctx);
  pushUser(s.branch, "继续", s.clock.nowMs);
  pushError(s.branch, "Connection error.", s.clock.nowMs);
  await settle(s.fake, s.ctx);
  s.clock.advance(30_000);
  assert.equal(resumeMessages(s.fake).length, 4);
  assert.equal(resumeMessages(s.fake)[3].message.details.attempt, 1);
});

test("R2 等待中的续跑重载后按剩余时间发出，只发一次", async () => {
  const first = setup({ start: T0 });
  await startSession(first.fake, first.ctx);
  pushError(first.branch, "Connection error.", T0);
  await settle(first.fake, first.ctx);
  await first.fake.emit("session_shutdown", { type: "session_shutdown" }, first.ctx);

  const second = setup({ piAgentRoot: first.root, start: T0 + 10_000, branch: first.branch });
  await startSession(second.fake, second.ctx);
  second.clock.advance(19_999);
  assert.equal(second.fake.messages.length, 0);
  second.clock.advance(1);
  assert.equal(resumeMessages(second.fake).length, 1);
  assert.equal(resumeMessages(second.fake)[0].message.details.errorMessage, "Connection error.");

  // 发出后再重载，即使分支还没记下这条消息，状态文件里也不再有它。
  const third = setup({ piAgentRoot: first.root, start: T0 + 40_000, branch: first.branch });
  await startSession(third.fake, third.ctx);
  third.clock.advance(500_000);
  assert.equal(third.fake.messages.length, 0);
});

test("R2 过期不足 10 分钟的续跑补发；更久的丢弃并告警，不显示成已完成", async () => {
  for (const [late, expected] of [[9 * 60_000, 1], [11 * 60_000, 0]]) {
    const first = setup({ start: T0 });
    await startSession(first.fake, first.ctx);
    pushError(first.branch, "Connection error.", T0);
    await settle(first.fake, first.ctx);
    await first.fake.emit("session_shutdown", { type: "session_shutdown" }, first.ctx);
    const second = setup({ piAgentRoot: first.root, start: T0 + 30_000 + late, branch: first.branch });
    await startSession(second.fake, second.ctx);
    second.clock.advance(500_000);
    assert.equal(resumeMessages(second.fake).length, expected, String(late));
    if (expected === 0) {
      assert.match(openAlerts(first.root)[0].text, /已过期.*继续/);
      assert.equal(readState(first.root).finalSettled, false);
    }
  }
});

test("R2 重载前被取消、或用户之后说过话的续跑不恢复", async () => {
  const cancelled = setup({ start: T0 });
  await startSession(cancelled.fake, cancelled.ctx);
  pushError(cancelled.branch, "Connection error.", T0);
  await settle(cancelled.fake, cancelled.ctx);
  await cancelled.fake.commands.get("xh-resume").handler("cancel", cancelled.ctx);

  const spoken = setup({ start: T0 });
  await startSession(spoken.fake, spoken.ctx);
  pushError(spoken.branch, "Connection error.", T0);
  await settle(spoken.fake, spoken.ctx);
  pushUser(spoken.branch, "先别跑了", T0 + 1000);

  for (const before of [cancelled, spoken]) {
    const after = setup({ piAgentRoot: before.root, start: T0 + 5000, branch: before.branch });
    await startSession(after.fake, after.ctx);
    after.clock.advance(500_000);
    assert.equal(after.fake.messages.length, 0);
  }
});

test("R3 /xh-resume cancel 如实说明续跑和排队提醒", async () => {
  const run = async (withResume: boolean, withEvent: boolean) => {
    const s = setup();
    await startSession(s.fake, s.ctx);
    if (withResume) {
      pushError(s.branch, "Connection error.", s.clock.nowMs);
      await settle(s.fake, s.ctx);
    }
    if (withEvent) {
      await startBgRun(s.fake, s.ctx, { callId: "c-a", taskId: "t-a", name: "任务A" });
      s.idle.value = false;
      s.fake.emitTerminal(terminalPayload("t-a", "completed", "任务A"));
      s.idle.value = true;
    }
    await s.fake.commands.get("xh-resume").handler("cancel", s.ctx);
    return { text: s.ui.notifications.at(-1)!.message, wakes: wakeMessages(s.fake).length };
  };
  assert.deepEqual(await run(false, false), { text: "自动续跑: 当前没有等待中的续跑", wakes: 0 });
  assert.deepEqual(await run(true, false), { text: "自动续跑: 已取消本次等待（开关仍开启）", wakes: 0 });
  assert.deepEqual(await run(false, true), { text: "自动续跑: 当前没有等待中的续跑；排队中的后台提醒已发给模型", wakes: 1 });
  assert.deepEqual(await run(true, true), { text: "自动续跑: 已取消本次等待（开关仍开启）；排队中的后台提醒已发给模型", wakes: 1 });
});

test("R5 续跑次数用完记告警，会话不算完成；用户发消息或回复成功后解除", async () => {
  for (const clear of ["input", "success"]) {
    const s = setup();
    await startSession(s.fake, s.ctx);
    await exhaustResumes(s);
    assert.equal(openAlerts(s.root).length, 1);
    assert.equal(openAlerts(s.root)[0].kind, "resume_stopped");
    assert.match(openAlerts(s.root)[0].text, /3 次仍失败/);
    assert.equal(readState(s.root).finalSettled, false);

    // 重开会话后告警和“未完成”都还在。
    const again = setup({ piAgentRoot: s.root, start: s.clock.nowMs, branch: s.branch });
    await startSession(again.fake, again.ctx);
    assert.equal(readState(s.root).finalSettled, false);

    if (clear === "input") {
      await again.fake.emit("input", { type: "input", text: "继续", source: "rpc" }, again.ctx);
      assert.equal(openAlerts(s.root).length, 0, "发消息即解除");
      pushUser(again.branch, "继续", again.clock.nowMs);
      pushAssistant(again.branch, {}, again.clock.nowMs);
    }
    else {
      await again.fake.emit("message_end", { type: "message_end", message: { role: "assistant", stopReason: "stop" } }, again.ctx);
      assert.equal(openAlerts(s.root).length, 0, "回复成功即解除");
      pushAssistant(again.branch, {}, again.clock.nowMs);
    }
    await settle(again.fake, again.ctx);
    assert.equal(openAlerts(s.root).length, 0, clear);
    assert.equal(readState(s.root).finalSettled, true, clear);
  }
});

test("A1 卡住事件重启后保留真实分钟数", async () => {
  const first = setup({ start: T0, env: { XH_BG_STALL_MINUTES: "7" } });
  await startSession(first.fake, first.ctx);
  await emitRunningToolResult(first.fake, first.ctx, { taskId: "t-s", name: "慢任务" });
  first.idle.value = false;
  first.clock.advance(7 * 60_000);
  await flushAsync();
  assert.equal(readState(first.root).pending[0].status, "stalled:7");
  const second = setup({ piAgentRoot: first.root, start: first.clock.nowMs });
  await startSession(second.fake, second.ctx);
  second.clock.advance(30_000);
  await flushAsync();
  assert.match(wakeMessages(second.fake)[0].message.content, /no output for 7m/);
});

test("A2 清理时保留仍在运行的进程写的状态文件，删掉已退出进程的旧文件", async () => {
  const root = newRoot();
  const old = T0 - 31 * 24 * 3_600_000;
  writeStateFile(root, { sessionId: "live", ownerPid: process.pid, updatedAt: old }, "live");
  writeStateFile(root, { sessionId: "gone", ownerPid: 2_147_000_001, updatedAt: old }, "gone");
  const s = setup({ piAgentRoot: root, start: T0 });
  await startSession(s.fake, s.ctx);
  assert.equal(stateOrNull(root, "live") !== null, true);
  assert.equal(stateOrNull(root, "gone"), null);
});

test("A3 发了消息却没有跑起来：之后的自动唤醒不被一直挡住", async () => {
  const s = setup();
  await startSession(s.fake, s.ctx);
  await startBgRun(s.fake, s.ctx, { callId: "c-a", taskId: "t-a", name: "任务A" });
  await s.fake.emit("input", { type: "input", text: "没有密钥", source: "rpc" }, s.ctx);
  s.fake.emitTerminal(terminalPayload("t-a", "completed", "任务A"));
  assert.equal(wakeMessages(s.fake).length, 0, "刚发消息时先让用户那一轮开始");
  s.clock.advance(60_000);
  assert.equal(wakeMessages(s.fake).length, 1);
});

test("A3 那一轮正在启动或已经在跑时，自动唤醒仍然等着", async () => {
  for (const started of ["before_agent_start", "busy"]) {
    const s = setup();
    await startSession(s.fake, s.ctx);
    await startBgRun(s.fake, s.ctx, { callId: "c-a", taskId: "t-a", name: "任务A" });
    await s.fake.emit("input", { type: "input", text: "你好", source: "rpc" }, s.ctx);
    if (started === "busy") s.idle.value = false;
    else await s.fake.emit("before_agent_start", { type: "before_agent_start", messageType: "user" }, s.ctx);
    s.fake.emitTerminal(terminalPayload("t-a", "completed", "任务A"));
    s.clock.advance(300_000);
    assert.equal(wakeMessages(s.fake).length, 0, started);
  }
});
