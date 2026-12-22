// starter-slice1/extensions/xh-resilience/arbiter.claude.test.ts（主控验收反向测试，辅助函数复制自 arbiter.test.ts）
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
  isProcessAlive?: (pid: number) => boolean;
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
    ...(options.isProcessAlive === undefined ? {} : { isProcessAlive: options.isProcessAlive }),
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

test("反向1：摘要按用户消息时间戳锚定，同一轮多次请求与下一轮都贴回同一条，不贴到新消息上", async () => {
  const { clock, fake, ctx, idle } = setup();
  await startSession(fake, ctx);
  await startBgRun(fake, ctx, { callId: "c-a", taskId: "t-a", name: "任务A" });
  idle.value = false;
  fake.emitTerminal(terminalPayload("t-a", "failed", "任务A"));
  await fake.emit("input", { type: "input", text: "先看别的", source: "interactive" }, ctx);
  const tsUser = clock.nowMs;
  const base = [{ role: "user", content: "先看别的", timestamp: tsUser }];
  const first = await fake.emit("context", { type: "context", messages: base }, ctx);
  const injected = first.messages[0].content as string;
  assert.ok(injected.includes("[XH_PENDING_EVENTS]") && injected.includes("任务A"));
  // 同一轮第二次请求：历史多了助手与工具结果
  const second = await fake.emit("context", { type: "context", messages: [...base, { role: "assistant", content: "好" }, { role: "toolResult", content: "x" }] }, ctx);
  assert.equal(second.messages[0].content, injected);
  idle.value = true;
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  // 下一轮：新用户消息（同样文字、不同时间戳）不应被贴摘要
  const nextTurn = [...base, { role: "assistant", content: "好" }, { role: "user", content: "先看别的", timestamp: tsUser + 5000 }];
  const third = await fake.emit("context", { type: "context", messages: nextTurn }, ctx);
  assert.equal(third.messages[0].content, injected, "旧消息仍带同一段摘要，前缀不变");
  assert.equal(third.messages[2].content, "先看别的", "新消息不带摘要");
  assert.equal(fake.entries.length, 0);
});

test("反向2：用户值文件把连续自动唤醒上限设为 2，第 3 次不再唤醒，状态文件 maxAutoTurns=2", async () => {
  const { fake, ctx, idle, root } = setup({ userValues: { maxAutoTurns: 2 } });
  await startSession(fake, ctx);
  for (let i = 1; i <= 3; i++) {
    await startBgRun(fake, ctx, { callId: "c" + i, taskId: "t" + i, name: "job" + i });
    idle.value = false;
    fake.emitTerminal(terminalPayload("t" + i, "completed", "job" + i));
    idle.value = true;
    await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  }
  assert.equal(wakeMessages(fake).length, 2);
  const state = readState(root);
  assert.equal(state.maxAutoTurns, 2);
  assert.equal(state.paused, "budget");
  assert.ok(state.alerts[0].text.includes("2"), "告警文字写实际上限");
});

test("反向3：失败、疑似卡住、完成三类同时在队列：唤醒消息里顺序为失败在前、完成在后", async () => {
  const { fake, ctx, idle } = setup({ env: { XH_BG_STALL_MINUTES: "1" }, statFile: () => ({ size: 10, mtimeMs: 1 }) });
  await startSession(fake, ctx);
  await startBgRun(fake, ctx, { callId: "c-ok", taskId: "t-ok", name: "好任务" });
  await startBgRun(fake, ctx, { callId: "c-bad", taskId: "t-bad", name: "坏任务" });
  idle.value = false;
  fake.emitTerminal(terminalPayload("t-ok", "completed", "好任务"));
  fake.emitTerminal(terminalPayload("t-bad", "failed", "坏任务"));
  idle.value = true;
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  const text = JSON.stringify(wakes[0]);
  assert.ok(text.indexOf("坏任务") < text.indexOf("好任务"), "失败排在完成前");
});

function pushBgRunB8(branch: any[], task: any, ts: number) {
  branch.push({ type: "message", id: "t-" + branch.length, parentId: null, timestamp: new Date(ts).toISOString(),
    message: { role: "toolResult", toolName: "bg_run", toolCallId: "call-" + branch.length, content: [{ type: "text", text: "Started background task " + task.name + " (" + task.id + ")" }], details: { task }, isError: false, timestamp: ts } });
}

test("反向4（第八批）：恢复后补发前用户先发了消息：不再单独开唤醒轮，摘要随用户这一轮带上", async () => {
  const start = 1_800_000_000_000;
  const root = newRoot();
  const branch: any[] = [];
  pushBgRunB8(branch, { id: "t-x", name: "任务X", outputPath: ".pi\\tasks\\t-x.output", status: "running", isAgent: false, triggerOnCompletion: false }, start - 50_000);
  pushNotification(branch, { id: "t-x", name: "任务X", status: "failed" }, start - 40_000);
  const { clock, fake, ctx } = setup({ piAgentRoot: root, start, branch });
  await fake.emit("session_start", { type: "session_start", reason: "resume" }, ctx);
  clock.advance(10_000);
  await fake.emit("input", { type: "input", text: "继续", source: "interactive" }, ctx);
  const result = await fake.emit("context", { type: "context", messages: [{ role: "user", content: "继续", timestamp: clock.nowMs }] }, ctx);
  assert.ok(result && String(result.messages[0].content).includes("[XH_PENDING_EVENTS]"), "摘要随用户这一轮");
  assert.ok(String(result.messages[0].content).includes("任务X"));
  clock.advance(60_000);
  await flushAsync();
  assert.equal(wakeMessages(fake).length, 0, "不再单独开唤醒轮");
  assert.deepEqual(readState(root).pending, []);
});

// ---------------------------------------------------------------------------
// M2 第三轮：任务结束通知还在排队时服务重启，恢复后的运行数与补发唤醒内容
// ---------------------------------------------------------------------------

function writePendingState(root: string, pending: any[], start: number) {
  fs.mkdirSync(stateDir(root), { recursive: true });
  fs.writeFileSync(
    path.join(stateDir(root), "sess-1.json"),
    JSON.stringify({ sessionId: "sess-1", queueLength: pending.length, paused: null, autoTurns: 0, maxAutoTurns: 6, runningBgTasks: 1, finalSettled: false, lastSettledAt: 0, alerts: [], pending, updatedAt: start - 20_000 }),
    "utf8",
  );
}

test("M2-3 反向1：结束已排队但通知丢失的任务恢复后不算运行中；补发唤醒指向输出文件而不是“上面的通知”", async () => {
  const start = 1_800_000_000_000;
  const root = newRoot();
  const branch: any[] = [];
  pushBgRunB8(branch, { id: "t-r", name: "rs-a", outputPath: ".pi\\tasks\\t-r.output", status: "running", isAgent: false }, start - 60_000);
  writePendingState(root, [{ kind: "terminal", taskId: "t-r", taskName: "rs-a", status: "completed", at: start - 30_000 }], start);
  const { clock, fake, ctx } = setup({ piAgentRoot: root, start, branch });
  await fake.emit("session_start", { type: "session_start", reason: "resume" }, ctx);
  assert.equal(readState(root).runningBgTasks, 0, "已结束的任务不再计入运行数");
  clock.advance(31_000);
  await flushAsync();
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1, "30 秒内补发一次");
  const text = String(wakes[0].message.content);
  assert.ok(text.includes(".pi\\tasks\\t-r.output"), "唤醒里带输出文件路径：" + text);
  assert.ok(text.includes("service restart"));
  assert.ok(!text.includes("See the notifications above"), "不再指向不存在的通知");
  assert.deepEqual(readState(root).pending, []);
});

test("M2-3 反向2：同时恢复一个真正还在跑的任务：它仍算运行中，补发只指向已结束那个的输出文件", async () => {
  const start = 1_800_000_000_000;
  const root = newRoot();
  const branch: any[] = [];
  pushBgRunB8(branch, { id: "t-done", name: "已完", outputPath: "done.output", status: "running", isAgent: false }, start - 60_000);
  pushBgRunB8(branch, { id: "t-live", name: "还在跑", outputPath: "live.output", status: "running", isAgent: false }, start - 59_000);
  writePendingState(root, [{ kind: "terminal", taskId: "t-done", taskName: "已完", status: "failed", at: start - 30_000 }], start);
  const { clock, fake, ctx } = setup({ piAgentRoot: root, start, branch });
  await fake.emit("session_start", { type: "session_start", reason: "resume" }, ctx);
  assert.equal(readState(root).runningBgTasks, 1, "只剩还在跑的那个");
  clock.advance(31_000);
  await flushAsync();
  const text = String(wakeMessages(fake)[0]?.message.content ?? "");
  assert.ok(text.includes("已完: done.output"), text);
  assert.ok(!text.includes("live.output"), "还在跑的任务不出现在唤醒里");
});

test("M2-3 反向3：通知已在分支里（未读）的正常恢复：唤醒仍写“见上面的通知”，不附输出文件", async () => {
  const start = 1_800_000_000_000;
  const root = newRoot();
  const branch: any[] = [];
  pushBgRunB8(branch, { id: "t-n", name: "有通知", outputPath: "n.output", status: "running", isAgent: false }, start - 60_000);
  pushNotification(branch, { id: "t-n", name: "有通知", status: "completed" }, start - 40_000);
  const { clock, fake, ctx } = setup({ piAgentRoot: root, start, branch });
  await fake.emit("session_start", { type: "session_start", reason: "resume" }, ctx);
  assert.equal(readState(root).runningBgTasks, 0);
  clock.advance(31_000);
  await flushAsync();
  const text = String(wakeMessages(fake)[0]?.message.content ?? "");
  assert.ok(text.includes("See the notifications above"), text);
  assert.ok(!text.includes("n.output"));
});

// ---------------------------------------------------------------------------
// 服务重启时任务进程被一起杀掉：分支里没有结束通知，恢复时核对进程是否还在
// ---------------------------------------------------------------------------

function deadOrAlive(alivePids: number[], calls: number[] = []) {
  return (pid: number) => { calls.push(pid); return alivePids.includes(pid); };
}

test("进程已不在：恢复后不算运行中，30 秒内补发一次唤醒，按已停止处理并指向输出文件", async () => {
  const start = 1_800_000_000_000;
  const root = newRoot();
  const branch: any[] = [];
  pushBgRunB8(branch, { id: "t-dead", name: "quiet-y", outputPath: ".pi\\tasks\\t-dead.output", status: "running", isAgent: false, pid: 4321 }, start - 600_000);
  const calls: number[] = [];
  const { clock, fake, ctx } = setup({ piAgentRoot: root, start, branch, isProcessAlive: deadOrAlive([], calls) });
  await fake.emit("session_start", { type: "session_start", reason: "resume" }, ctx);
  assert.deepEqual(calls, [4321]);
  assert.equal(readState(root).runningBgTasks, 0, "死掉的任务不再计入运行数");
  clock.advance(31_000);
  await flushAsync();
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1, "补发一次");
  const text = String(wakes[0].message.content);
  assert.ok(text.includes("quiet-y (killed)"), text);
  assert.ok(text.includes(".pi\\tasks\\t-dead.output") && text.includes("service restart"), text);
  const tasks = wakes[0].message.details?.tasks ?? [];
  assert.ok(tasks.some((task: any) => task.id === "t-dead" && task.status === "killed"), "唤醒 details 带已停止状态：" + JSON.stringify(tasks));
});

test("进程还在：照旧算运行中，不补发", async () => {
  const start = 1_800_000_000_000;
  const root = newRoot();
  const branch: any[] = [];
  pushBgRunB8(branch, { id: "t-live", name: "还在跑", outputPath: "live.output", status: "running", isAgent: false, pid: 777 }, start - 60_000);
  const { clock, fake, ctx } = setup({ piAgentRoot: root, start, branch, isProcessAlive: deadOrAlive([777]) });
  await fake.emit("session_start", { type: "session_start", reason: "resume" }, ctx);
  assert.equal(readState(root).runningBgTasks, 1);
  clock.advance(31_000);
  await flushAsync();
  assert.equal(wakeMessages(fake).length, 0);
});

test("没有进程号或核对抛错：保持原样算运行中，不误判为结束", async () => {
  const start = 1_800_000_000_000;
  const root = newRoot();
  const branch: any[] = [];
  pushBgRunB8(branch, { id: "t-nopid", name: "无进程号", outputPath: "a.output", status: "running", isAgent: false }, start - 60_000);
  pushBgRunB8(branch, { id: "t-err", name: "核对出错", outputPath: "b.output", status: "running", isAgent: false, pid: 55 }, start - 59_000);
  const calls: number[] = [];
  const { clock, fake, ctx } = setup({ piAgentRoot: root, start, branch, isProcessAlive: (pid: number) => { calls.push(pid); throw new Error("boom"); } });
  await fake.emit("session_start", { type: "session_start", reason: "resume" }, ctx);
  assert.deepEqual(calls, [55], "没有进程号的不核对");
  assert.equal(readState(root).runningBgTasks, 2);
  clock.advance(31_000);
  await flushAsync();
  assert.equal(wakeMessages(fake).length, 0);
});

test("一死一活混在一起：只补发死掉的那个，活的仍算运行中", async () => {
  const start = 1_800_000_000_000;
  const root = newRoot();
  const branch: any[] = [];
  pushBgRunB8(branch, { id: "t-a", name: "已死", outputPath: "dead.output", status: "running", isAgent: false, pid: 1 }, start - 60_000);
  pushBgRunB8(branch, { id: "t-b", name: "活着", outputPath: "alive.output", status: "running", isAgent: false, pid: 2 }, start - 59_000);
  const { clock, fake, ctx } = setup({ piAgentRoot: root, start, branch, isProcessAlive: deadOrAlive([2]) });
  await fake.emit("session_start", { type: "session_start", reason: "resume" }, ctx);
  assert.equal(readState(root).runningBgTasks, 1);
  clock.advance(31_000);
  await flushAsync();
  const text = String(wakeMessages(fake)[0]?.message.content ?? "");
  assert.ok(text.includes("已死: dead.output"), text);
  assert.ok(!text.includes("alive.output"));
});

test("分支里已有结束通知且模型已读：不核对进程、不重复补发", async () => {
  const start = 1_800_000_000_000;
  const root = newRoot();
  const branch: any[] = [];
  pushBgRunB8(branch, { id: "t-n", name: "有通知", outputPath: "n.output", status: "running", isAgent: false, pid: 9 }, start - 60_000);
  pushNotification(branch, { id: "t-n", name: "有通知", status: "completed" }, start - 40_000);
  pushAssistant(branch, { role: "assistant", content: [{ type: "text", text: "看过了" }] }, start - 30_000);
  const calls: number[] = [];
  const { clock, fake, ctx } = setup({ piAgentRoot: root, start, branch, isProcessAlive: deadOrAlive([], calls) });
  await fake.emit("session_start", { type: "session_start", reason: "resume" }, ctx);
  assert.deepEqual(calls, []);
  clock.advance(31_000);
  await flushAsync();
  assert.equal(wakeMessages(fake).length, 0);
});

test("恢复时留着的卡住告警：任务进程已不在，告警随之标为已处理", async () => {
  const start = 1_800_000_000_000;
  const root = newRoot();
  const branch: any[] = [];
  pushBgRunB8(branch, { id: "t-s", name: "卡住的", outputPath: "s.output", status: "running", isAgent: false, pid: 31 }, start - 600_000);
  fs.mkdirSync(stateDir(root), { recursive: true });
  fs.writeFileSync(path.join(stateDir(root), "sess-1.json"), JSON.stringify({ sessionId: "sess-1", queueLength: 0, paused: null, autoTurns: 1, maxAutoTurns: 6, runningBgTasks: 1, finalSettled: false, lastSettledAt: 0,
    alerts: [{ id: "task_stuck-1-1", kind: "task_stuck", taskId: "t-s", taskName: "卡住的", text: "任务 卡住的 可能卡死", createdAt: start - 100_000, resolved: false }], pending: [], updatedAt: start - 90_000 }), "utf8");
  const { fake, ctx } = setup({ piAgentRoot: root, start, branch, isProcessAlive: deadOrAlive([]) });
  await fake.emit("session_start", { type: "session_start", reason: "resume" }, ctx);
  const state = readState(root);
  assert.equal(state.runningBgTasks, 0);
  assert.ok(state.alerts.every((alert: any) => alert.resolved === true), JSON.stringify(state.alerts));
});

test("默认核对：本进程算活着，不存在的进程号算已不在", async () => {
  const start = 1_800_000_000_000;
  const root = newRoot();
  const branch: any[] = [];
  pushBgRunB8(branch, { id: "t-self", name: "本进程", outputPath: "self.output", status: "running", isAgent: false, pid: process.pid }, start - 60_000);
  pushBgRunB8(branch, { id: "t-gone", name: "不存在", outputPath: "gone.output", status: "running", isAgent: false, pid: 2_147_000_001 }, start - 59_000);
  const { fake, ctx } = setup({ piAgentRoot: root, start, branch });
  await fake.emit("session_start", { type: "session_start", reason: "resume" }, ctx);
  assert.equal(readState(root).runningBgTasks, 1);
});
