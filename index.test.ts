// starter-slice1/extensions/xh-resilience/index.test.ts
// Unit tests for xh-resilience; run with: node --test starter-slice1/extensions/xh-resilience/index.test.ts
import test from "node:test";
import assert from "node:assert/strict";
import * as path from "node:path";
import xhResilience, {
  createXhResilience,
  isNetworkModelErrorText,
  modelErrorHttpStatus,
  countResumeAttempts,
  resolveStallThresholdMs,
  resolveCoalesceMs,
  resolveCoalesceEnabled,
  rewriteBgRunCompletionGuidance,
} from "./index.ts";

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

test("网络错误判定：状态码与传输层关键词和前端一致", () => {
  assert.equal(modelErrorHttpStatus("Request failed with status code 400"), 400);
  assert.equal(modelErrorHttpStatus("HTTP 503 Service Unavailable"), 503);
  assert.equal(modelErrorHttpStatus("Connection error."), undefined);
  for (const text of [
    "Connection error.",
    "fetch failed",
    "ECONNRESET",
    "socket hang up",
    "Request timed out",
    "net::ERR_CONNECTION_REFUSED",
    "408 Request Timeout",
    "429 Too Many Requests",
    "500 Internal Server Error",
    "502 Bad Gateway",
    "503 Service Unavailable",
    "status code 504",
  ]) {
    assert.equal(isNetworkModelErrorText(text), true, text);
  }
  for (const text of [
    "",
    "400 Bad Request",
    "401 Unauthorized",
    "403 Forbidden",
    "404 Not Found",
    "422 Unprocessable Entity",
    "authentication failed",
    "invalid api key",
    "insufficient quota",
    "credit balance too low",
    "maximum context length exceeded",
    "unknown model foo",
    "model not found",
    "something completely unexpected",
  ]) {
    assert.equal(isNetworkModelErrorText(text), false, text);
  }
  assert.equal(resolveStallThresholdMs({}), 600_000);
  assert.equal(resolveStallThresholdMs({ XH_BG_STALL_MINUTES: "1" }), 60_000);
  assert.equal(resolveStallThresholdMs({ XH_BG_STALL_MINUTES: "bad" }), 600_000);
});

// ---------------------------------------------------------------------------
// Auto-resume
// ---------------------------------------------------------------------------

test("网络错误后按 30/60/120 秒续跑，最多 3 次", async () => {
  const { clock, branch, fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  const delays = [30_000, 60_000, 120_000];

  for (let i = 0; i < 3; i++) {
    const erroredAt = clock.nowMs;
    pushError(branch, "Connection error.", erroredAt);
    await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
    assert.equal(fake.messages.length, i, "not before the delay");
    clock.advance(delays[i] - 1);
    assert.equal(fake.messages.length, i, "still waiting one ms before due");
    clock.advance(1);
    assert.equal(fake.messages.length, i + 1, `attempt ${i + 1} fired`);
    const sent = fake.messages[i];
    assert.equal(sent.message.customType, "xh_net_resume");
    assert.equal(sent.message.display, true);
    assert.equal(
      sent.message.content,
      `网络中断后自动续跑（第 ${i + 1}/3 次）。请从中断处继续，不要重复已完成的步骤。`,
    );
    assert.deepEqual(sent.message.details, {
      attempt: i + 1,
      max: 3,
      delayMs: delays[i],
      erroredAt,
      errorMessage: "Connection error.",
    });
    assert.equal(sent.options.triggerTurn, true);
    assert.equal(sent.options.deliverAs, "followUp");
    // Pi persists the custom message and starts the next run; then that run fails again.
    pushCustomMessage(branch, "xh_net_resume", sent.message.content, sent.message.details, clock.nowMs);
    await fake.emit("agent_start", { type: "agent_start" }, ctx);
  }

  // Fourth consecutive network failure after three resumes: no further attempt.
  pushError(branch, "fetch failed", clock.nowMs);
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  clock.advance(1_000_000);
  assert.equal(fake.messages.length, 3);
  assert.ok(clock.unrefCount >= 3, "resume timers are unref()ed");
});

test("出现成功的 assistant 消息后计数清零", async () => {
  const { clock, branch, fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);

  pushError(branch, "ECONNRESET", clock.nowMs);
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  clock.advance(30_000);
  assert.equal(fake.messages.length, 1);
  pushCustomMessage(branch, "xh_net_resume", fake.messages[0].message.content, fake.messages[0].message.details, clock.nowMs);

  // A successful assistant message arrives (even a tool-use response) and resets the count.
  const okTs = clock.nowMs;
  pushSuccess(branch, okTs, "toolUse");
  await fake.emit("message_end", { type: "message_end", message: branch[branch.length - 1].message }, ctx);
  assert.equal(countResumeAttempts(branch), 0);

  // Next network failure starts again from attempt 1 / 30 s.
  pushError(branch, "Connection error.", clock.nowMs);
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  clock.advance(29_999);
  assert.equal(fake.messages.length, 1);
  clock.advance(1);
  assert.equal(fake.messages.length, 2);
  assert.equal(fake.messages[1].message.details.attempt, 1);
  assert.equal(fake.messages[1].message.details.delayMs, 30_000);
  assert.equal(fake.messages[1].message.details.errorMessage, "Connection error.");
});

test("非网络错误、用户中止、未知错误都不续跑", async () => {
  const cases: Array<{ name: string; message: any; aborted?: boolean }> = [
    { name: "400", message: { stopReason: "error", errorMessage: "400 Bad Request" } },
    { name: "401", message: { stopReason: "error", errorMessage: "401 Unauthorized" } },
    { name: "429? no, quota", message: { stopReason: "error", errorMessage: "insufficient quota" } },
    { name: "auth", message: { stopReason: "error", errorMessage: "invalid api key" } },
    { name: "context", message: { stopReason: "error", errorMessage: "maximum context length exceeded" } },
    { name: "unknown", message: { stopReason: "error", errorMessage: "totally unknown failure" } },
    { name: "aborted stopReason", message: { stopReason: "aborted", errorMessage: "Connection error." } },
    { name: "aborted event", message: { stopReason: "error", errorMessage: "Connection error." }, aborted: true },
    { name: "normal stop", message: { stopReason: "stop" } },
  ];
  for (const item of cases) {
    const { clock, branch, fake, ctx } = setup();
    await fake.emit("session_start", { type: "session_start" }, ctx);
    pushAssistant(branch, item.message, clock.nowMs);
    await fake.emit("agent_settled", { type: "agent_settled", aborted: item.aborted === true }, ctx);
    clock.advance(500_000);
    assert.equal(fake.messages.length, 0, item.name);
  }
});

test("assistant 的 errorMessage 为空时用文本内容判断，未知错误不续跑", async () => {
  const { clock, branch, fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  pushAssistant(
    branch,
    { stopReason: "error", errorMessage: "  ", content: [{ type: "text", text: "fetch failed" }] },
    clock.nowMs,
  );
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  clock.advance(30_000);
  assert.equal(fake.messages.length, 1);
  assert.equal(fake.messages[0].message.details.errorMessage, "fetch failed");

  const second = setup();
  await second.fake.emit("session_start", { type: "session_start" }, second.ctx);
  pushAssistant(second.branch, { stopReason: "error", errorMessage: "", content: [] }, second.clock.nowMs);
  await second.fake.emit("agent_settled", { type: "agent_settled", aborted: false }, second.ctx);
  second.clock.advance(500_000);
  assert.equal(second.fake.messages.length, 0);
});

test("Pi 还在自动重试时不触发：agent_end 不调度，只在 agent_settled 调度", async () => {
  const { clock, branch, fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  pushError(branch, "Connection reset by peer", clock.nowMs);

  // Each automatic retry ends with agent_end; no timer may be created there.
  for (let retry = 0; retry < 3; retry++) {
    await fake.emit("agent_end", { type: "agent_end", messages: [branch[branch.length - 1].message] }, ctx);
    assert.equal(clock.timeoutCount, 0);
    clock.advance(200_000);
    assert.equal(fake.messages.length, 0);
  }

  // Only once the run has fully settled may the extension start its own 30 s timer.
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  assert.equal(clock.timeoutCount, 1);
  clock.advance(29_999);
  assert.equal(fake.messages.length, 0);
  clock.advance(1);
  assert.equal(fake.messages.length, 1);
  assert.equal(fake.messages[0].message.customType, "xh_net_resume");
});

test("等待期间用户输入取消本次续跑", async () => {
  const { clock, branch, fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  pushError(branch, "Connection error.", clock.nowMs);
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  assert.equal(clock.timeoutCount, 1);
  clock.advance(10_000);
  await fake.emit("input", { type: "input", text: "我先问个问题", source: "interactive" }, ctx);
  assert.equal(clock.timeoutCount, 0);
  clock.advance(500_000);
  assert.equal(fake.messages.length, 0);

  // Same for a new agent run started before the timer fires.
  pushError(branch, "Connection error.", clock.nowMs);
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  assert.equal(clock.timeoutCount, 1);
  clock.advance(5_000);
  await fake.emit("agent_start", { type: "agent_start" }, ctx);
  clock.advance(500_000);
  assert.equal(fake.messages.length, 0);
});

test("/xh-resume off 取消等待并阻止续跑，on 重新开启", async () => {
  const { clock, branch, fake, ctx, ui } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  assert.equal(fake.commands.has("xh-resume"), true);
  const command = fake.commands.get("xh-resume");

  pushError(branch, "Connection error.", clock.nowMs);
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  assert.equal(clock.timeoutCount, 1);
  await command.handler("off", ctx);
  assert.equal(clock.timeoutCount, 0);
  assert.equal(fake.entries.at(-1).customType, "xh_resume_toggle");
  assert.equal(fake.entries.at(-1).data.enabled, false);
  clock.advance(500_000);
  assert.equal(fake.messages.length, 0);

  // While off, new network failures do not schedule anything.
  pushError(branch, "Connection error.", clock.nowMs);
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  clock.advance(500_000);
  assert.equal(fake.messages.length, 0);
  await command.handler("status", ctx);
  assert.equal(ui.statuses.xh_resume, "自动续跑: 关闭");
  assert.equal(fake.messages.length, 0, "status does not call the model");
  assert.match(ui.notifications.at(-1).message, /关闭/);

  await command.handler("on", ctx);
  assert.equal(fake.entries.at(-1).data.enabled, true);
  pushError(branch, "Connection error.", clock.nowMs);
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  clock.advance(30_000);
  assert.equal(fake.messages.length, 1);
  assert.equal(fake.messages[0].message.details.attempt, 1);

  await command.handler("bogus", ctx);
  assert.equal(ui.notifications.at(-1).level, "warning");
});

test("会话恢复后按已有 xh_net_resume 计数，不重复触发，开关可持久化", async () => {
  // Branch has a success, then two prior resumes, then a network error.
  const { clock, branch, fake, ctx } = setup();
  pushSuccess(branch, clock.nowMs - 100_000);
  pushCustomMessage(branch, "xh_net_resume", "first", { attempt: 1, max: 3 }, clock.nowMs - 90_000);
  pushCustomMessage(branch, "xh_net_resume", "second", { attempt: 2, max: 3 }, clock.nowMs - 50_000);
  const erroredAt = clock.nowMs;
  pushError(branch, "Connection error.", erroredAt);
  await fake.emit("session_start", { type: "session_start" }, ctx);
  assert.equal(fake.messages.length, 0);
  clock.advance(500_000);
  assert.equal(fake.messages.length, 0, "restore itself does not schedule a duplicate");

  // The next settled error uses attempt 3 / 120 s.
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  clock.advance(119_999);
  assert.equal(fake.messages.length, 0);
  clock.advance(1);
  assert.equal(fake.messages.length, 1);
  assert.equal(fake.messages[0].message.details.attempt, 3);
  assert.equal(fake.messages[0].message.details.delayMs, 120_000);
  assert.equal(fake.messages[0].message.details.erroredAt, erroredAt);
  pushCustomMessage(branch, "xh_net_resume", fake.messages[0].message.content, fake.messages[0].message.details, clock.nowMs);
  pushError(branch, "Connection error.", clock.nowMs);
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  clock.advance(1_000_000);
  assert.equal(fake.messages.length, 1, "three attempts already used");

  // Persisted off toggle is read back in a fresh extension instance.
  const second = setup();
  pushSuccess(second.branch, second.clock.nowMs - 60_000);
  second.branch.push({
    type: "custom",
    customType: "xh_resume_toggle",
    data: { enabled: false, updatedAt: new Date(second.clock.nowMs - 50_000).toISOString() },
    id: "toggle-1",
    parentId: null,
    timestamp: new Date(second.clock.nowMs - 50_000).toISOString(),
  });
  pushError(second.branch, "Connection error.", second.clock.nowMs);
  await second.fake.emit("session_start", { type: "session_start" }, second.ctx);
  assert.equal(second.ui.statuses.xh_resume, "自动续跑: 关闭");
  await second.fake.emit("agent_settled", { type: "agent_settled", aborted: false }, second.ctx);
  second.clock.advance(500_000);
  assert.equal(second.fake.messages.length, 0);
});

// ---------------------------------------------------------------------------
// Background watchdog
// ---------------------------------------------------------------------------

test("看门狗：静默超过阈值只报一次，输出增长后重新计时", async () => {
  const cwd = "X:\\proj";
  let currentStat = { size: 100, mtimeMs: 1_000 };
  const statPaths: string[] = [];
  const { clock, branch, fake, ctx } = setup({
    env: { XH_BG_STALL_MINUTES: "1", XH_BG_STALL_ESCALATE: "off" },
    statFile: (p: string) => {
      statPaths.push(p);
      return currentStat;
    },
  });
  await fake.emit("session_start", { type: "session_start" }, ctx);
  const relativeOutput = ".pi\\tasks\\sess-1\\t1.output";
  const expectedOutput = path.resolve(cwd, relativeOutput);
  await fake.emit(
    "tool_result",
    {
      type: "tool_result",
      toolName: "bg_run",
      isError: false,
      input: {},
      content: [],
      details: {
        task: {
          id: "t1",
          name: "重建销售索引",
          outputPath: relativeOutput,
          status: "running",
          isAgent: false,
          cwd,
        },
      },
    },
    ctx,
  );
  assert.equal(clock.intervalCount, 1);
  assert.ok(clock.unrefCount >= 1, "watchdog interval is unref()ed");
  assert.equal(statPaths[0], expectedOutput);

  // 30 s: unchanged but below the 1-minute threshold -> silent.
  clock.advance(30_000);
  assert.equal(fake.messages.length, 0);
  // 60 s: still unchanged -> one xh_bg_stall.
  clock.advance(30_000);
  assert.equal(fake.messages.length, 1);
  const first = fake.messages[0];
  assert.equal(first.message.customType, "xh_bg_wake");
  assert.equal(first.message.display, true);
  assert.equal(
    first.message.content,
    "[XH_BG_WAKE] 1 background task may be stalled: 重建销售索引 (no output for 1m, may be stuck). See the notifications above.",
  );
  assert.deepEqual(first.message.details, {
    tasks: [],
    stalls: [
      {
        taskId: "t1",
        name: "重建销售索引",
        minutes: 1,
        silentMs: 60_000,
        thresholdMs: 60_000,
        outputPath: expectedOutput,
      },
    ],
    coalescedMs: 0,
  });
  assert.equal(first.options.triggerTurn, true);
  assert.equal(first.options.deliverAs, "followUp");

  // Same silence segment: no repeats even after several more minutes.
  clock.advance(300_000);
  assert.equal(fake.messages.length, 1);

  // Output grows: observation resets the clock and arms a new segment.
  currentStat = { size: 250, mtimeMs: 2_000 };
  clock.advance(30_000); // check observes change -> lastChangeAt = now
  assert.equal(fake.messages.length, 1);
  clock.advance(30_000); // 30 s into new segment
  assert.equal(fake.messages.length, 1);
  clock.advance(30_000); // 60 s into new segment -> report once more
  assert.equal(fake.messages.length, 2);
  assert.equal(fake.messages[1].message.customType, "xh_bg_wake");
  assert.equal(fake.messages[1].message.details.stalls[0].silentMs, 60_000);
  assert.equal(fake.messages[1].message.details.stalls[0].outputPath, expectedOutput);

  // Another growth resets without reporting, and the very next check confirms silence < threshold.
  currentStat = { size: 300, mtimeMs: 3_000 };
  clock.advance(30_000);
  assert.equal(fake.messages.length, 2);
  clock.advance(30_000);
  assert.equal(fake.messages.length, 2);
});

test("看门狗：输出在阈值前增长就重新计时，不误报", async () => {
  let currentStat = { size: 10, mtimeMs: 100 };
  const { clock, fake, ctx } = setup({ env: { XH_BG_STALL_MINUTES: "1" }, statFile: () => currentStat });
  await fake.emit("session_start", { type: "session_start" }, ctx);
  await fake.emit(
    "tool_result",
    { toolName: "bg_run", isError: false, details: { task: { id: "g1", name: "搬运", outputPath: "out.log", status: "running", isAgent: false } } },
    ctx,
  );
  clock.advance(30_000); // 30 s unchanged
  currentStat = { size: 20, mtimeMs: 200 };
  clock.advance(30_000); // 60 s total but observed growth -> timer resets here
  assert.equal(fake.messages.length, 0);
  clock.advance(30_000); // 30 s since growth
  assert.equal(fake.messages.length, 0);
  clock.advance(30_000); // 60 s since growth
  assert.equal(fake.messages.length, 1);
});

test("看门狗：任务结束通知后停止监视，不再报警", async () => {
  const { clock, branch, fake, ctx } = setup({ env: { XH_BG_STALL_MINUTES: "1" } });
  await fake.emit("session_start", { type: "session_start" }, ctx);
  await fake.emit(
    "tool_result",
    { toolName: "bg_run", isError: false, details: { task: { id: "t1", name: "任务一", outputPath: "a.log", status: "running", isAgent: false } } },
    ctx,
  );
  assert.equal(clock.intervalCount, 1);
  clock.advance(30_000);
  // Live notification arrives as a custom message; extension observes it via message_end.
  const notification = {
    role: "custom",
    customType: "background-task-notification",
    content: "<background-task-notification><task-id>t1</task-id><status>completed</status></background-task-notification>",
    display: true,
    details: { id: "t1", name: "任务一", status: "completed", outputPath: "a.log" },
  };
  await fake.emit("message_end", { type: "message_end", message: notification }, ctx);
  assert.equal(clock.intervalCount, 0);
  clock.advance(300_000);
  assert.equal(fake.messages.length, 0);

  // Second task ends through the pi-background-tasks shared event bus.
  await fake.emit(
    "tool_result",
    { toolName: "bg_run", isError: false, details: { task: { id: "t2", name: "任务二", outputPath: "b.log", status: "running", isAgent: false } } },
    ctx,
  );
  assert.equal(clock.intervalCount, 1);
  clock.advance(30_000);
  fake.emitTerminal({ schema_version: "pi-background-tasks.extension-terminal.v1", task: { id: "t2", status: "failed" } });
  assert.equal(clock.intervalCount, 0);
  clock.advance(300_000);
  assert.equal(fake.messages.length, 0);

  // A notification persisted in the branch also stops restoring the task.
  pushBgRun(branch, { id: "t3", name: "任务三", outputPath: "c.log", status: "running", isAgent: false }, clock.nowMs);
  pushNotification(branch, { id: "t3", name: "任务三", status: "killed" }, clock.nowMs);
});

test("看门狗：只盯普通运行中的 bg_run 任务", async () => {
  const { clock, fake, ctx } = setup({ env: { XH_BG_STALL_MINUTES: "1" } });
  await fake.emit("session_start", { type: "session_start" }, ctx);
  // isAgent: true is not an ordinary background shell task.
  await fake.emit(
    "tool_result",
    { toolName: "bg_run", isError: false, details: { task: { id: "agent1", name: "子智能体", outputPath: "x.log", status: "running", isAgent: true } } },
    ctx,
  );
  // Already finished / errored calls are ignored.
  await fake.emit(
    "tool_result",
    { toolName: "bg_run", isError: false, details: { task: { id: "done1", name: "已完成", outputPath: "y.log", status: "completed", isAgent: false } } },
    ctx,
  );
  await fake.emit(
    "tool_result",
    { toolName: "bg_run", isError: true, details: { task: { id: "err1", name: "报错", outputPath: "z.log", status: "running", isAgent: false } } },
    ctx,
  );
  assert.equal(clock.intervalCount, 0);
  clock.advance(600_000);
  assert.equal(fake.messages.length, 0);

  // Missing outputPath or wrong tool name is ignored too.
  await fake.emit("tool_result", { toolName: "bash", isError: false, details: {} }, ctx);
  await fake.emit("tool_result", { toolName: "bg_run", isError: false, details: { task: { id: "no-path", name: "无路径", status: "running", isAgent: false } } }, ctx);
  clock.advance(600_000);
  assert.equal(fake.messages.length, 0);
});

test("看门狗：输出文件不存在也按静默计时，文件出现后重新计时", async () => {
  let currentStat: any = null;
  const { clock, fake, ctx } = setup({ env: { XH_BG_STALL_MINUTES: "1" }, statFile: () => currentStat });
  await fake.emit("session_start", { type: "session_start" }, ctx);
  await fake.emit(
    "tool_result",
    { toolName: "bg_run", isError: false, details: { task: { id: "n1", name: "等待输出", outputPath: "new.log", status: "running", isAgent: false } } },
    ctx,
  );
  clock.advance(30_000);
  currentStat = { size: 5, mtimeMs: 5_000 };
  clock.advance(30_000); // file appears -> resets
  assert.equal(fake.messages.length, 0);
  clock.advance(30_000);
  assert.equal(fake.messages.length, 0);
  clock.advance(30_000);
  assert.equal(fake.messages.length, 1);
});

test("看门狗：会话关闭时清掉计时器（含待续跑计时器）", async () => {
  const { clock, branch, fake, ctx } = setup({ env: { XH_BG_STALL_MINUTES: "1" } });
  await fake.emit("session_start", { type: "session_start" }, ctx);
  await fake.emit(
    "tool_result",
    { toolName: "bg_run", isError: false, details: { task: { id: "s1", name: "后台", outputPath: "s.log", status: "running", isAgent: false } } },
    ctx,
  );
  pushError(branch, "Connection error.", clock.nowMs);
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  assert.equal(clock.intervalCount, 1);
  assert.equal(clock.timeoutCount, 1);
  assert.ok(clock.unrefCount >= 2);

  await fake.emit("session_shutdown", { type: "session_shutdown", reason: "quit" }, ctx);
  assert.equal(clock.intervalCount, 0);
  assert.equal(clock.timeoutCount, 0);
  clock.advance(1_000_000);
  assert.equal(fake.messages.length, 0);
});

test("看门狗：会话恢复后已报过的任务不重复报，已结束任务不监视，输出增长后重新计时", async () => {
  let currentStat = { size: 50, mtimeMs: 500 };
  const ts = 1_800_000_000_000;
  const { clock, branch, fake, ctx } = setup({
    start: ts,
    env: { XH_BG_STALL_MINUTES: "1", XH_BG_STALL_ESCALATE: "off" },
    statFile: () => currentStat,
  });
  pushBgRun(branch, { id: "r1", name: "已报任务", outputPath: ".pi\\tasks\\r1.output", status: "running", isAgent: false }, ts - 120_000);
  pushCustomMessage(
    branch,
    "xh_bg_stall",
    "后台任务 已报任务（r1）已 1 分钟没有新输出，可能卡住了。请用 bg_logs 查看，必要时终止并重跑。",
    { taskId: "r1", name: "已报任务", silentMs: 60_000, thresholdMs: 60_000, outputPath: path.resolve("X:\\proj", ".pi\\tasks\\r1.output") },
    ts - 60_000,
  );
  pushBgRun(branch, { id: "r2", name: "已结束任务", outputPath: ".pi\\tasks\\r2.output", status: "running", isAgent: false }, ts - 120_000);
  pushNotification(branch, { id: "r2", name: "已结束任务", status: "completed" }, ts - 10_000);
  // 第八批起：最后一条助手消息之后的结束通知才算未读；这里补一条助手消息表示 r2 已被读过。
  pushAssistant(branch, { stopReason: "stop" }, ts - 5_000);
  await fake.emit("session_start", { type: "session_start" }, ctx);
  assert.equal(clock.intervalCount, 1);
  clock.advance(300_000);
  assert.equal(fake.messages.length, 0, "no duplicate for r1, no watch for r2");

  // Output changes -> new silence segment for r1.
  currentStat = { size: 80, mtimeMs: 800 };
  clock.advance(30_000); // observe change
  assert.equal(fake.messages.length, 0);
  clock.advance(30_000); // 30 s after change
  assert.equal(fake.messages.length, 0);
  clock.advance(30_000); // 60 s after change -> report again
  assert.equal(fake.messages.length, 1);
  assert.equal(fake.messages[0].message.customType, "xh_bg_wake");
  assert.equal(fake.messages[0].message.details.stalls[0].taskId, "r1");
  clock.advance(300_000);
  assert.equal(fake.messages.length, 1, "r2 never reported");
});

test("看门狗：恢复未报过的运行中任务会继续盯并按阈值报告", async () => {
  const ts = 1_800_000_000_000;
  const { clock, branch, fake, ctx } = setup({ start: ts, env: { XH_BG_STALL_MINUTES: "1" } });
  pushBgRun(branch, { id: "w1", name: "恢复任务", outputPath: "w.log", status: "running", isAgent: false }, ts - 30_000);
  await fake.emit("session_start", { type: "session_start" }, ctx);
  assert.equal(clock.intervalCount, 1);
  clock.advance(30_000);
  assert.equal(fake.messages.length, 0);
  clock.advance(30_000);
  assert.equal(fake.messages.length, 1);
  assert.equal(fake.messages[0].message.details.stalls[0].taskId, "w1");
});

// ---------------------------------------------------------------------------
// Entry point
// ---------------------------------------------------------------------------

test("默认导出注册扩展与 /xh-resume 命令", () => {
  const fake = createFakePi();
  xhResilience(fake.pi);
  assert.equal(fake.commands.has("xh-resume"), true);
  assert.match(fake.commands.get("xh-resume").description, /xh-resume/);
});

test("主控补测：/xh-resume cancel 只取消本次等待，开关保持开启，下次断网照常续跑", async () => {
  const { clock, branch, fake, ctx, ui } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  const command = fake.commands.get("xh-resume");
  const entriesBefore = fake.entries.length;

  pushError(branch, "Connection error.", clock.nowMs);
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  assert.equal(clock.timeoutCount, 1);
  await command.handler("cancel", ctx);
  assert.equal(clock.timeoutCount, 0);
  assert.equal(fake.entries.length, entriesBefore, "cancel does not persist a toggle entry");
  assert.match(ui.notifications.at(-1).message, /已取消本次等待/);
  clock.advance(500_000);
  assert.equal(fake.messages.length, 0);

  // Next failure still auto-resumes (attempt counter carries on, max 3).
  pushError(branch, "Connection error.", clock.nowMs);
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  assert.equal(clock.timeoutCount, 1);
  clock.advance(120_000);
  assert.equal(fake.messages.length, 1);
  assert.equal(fake.messages[0].message.customType, "xh_net_resume");

  await command.handler("cancel", ctx);
  assert.match(ui.notifications.at(-1).message, /没有等待中/);
});

// ---------------------------------------------------------------------------
// Coalesced background-task wake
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

test("合并唤醒：环境变量解析（默认 5 秒，上限固定 15 秒，off 关闭）", () => {
  assert.equal(resolveCoalesceMs({}), 5_000);
  assert.equal(resolveCoalesceMs({ XH_BG_COALESCE_MS: "2500" }), 2_500);
  assert.equal(resolveCoalesceMs({ XH_BG_COALESCE_MS: "60000" }), 15_000);
  assert.equal(resolveCoalesceMs({ XH_BG_COALESCE_MS: "nope" }), 5_000);
  assert.equal(resolveCoalesceEnabled({}), true);
  assert.equal(resolveCoalesceEnabled({ XH_BG_COALESCE: "off" }), false);
  assert.equal(resolveCoalesceEnabled({ XH_BG_COALESCE: "OFF" }), false);
  assert.equal(resolveCoalesceEnabled({ XH_BG_COALESCE: "on" }), true);
});

test("合并唤醒：tool_call 原地接管 bg_run，单个任务结束立即零延迟唤醒", async () => {
  const { clock, fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  const input = bgRunInput("build");
  await fake.emit(
    "tool_call",
    { type: "tool_call", toolName: "bg_run", toolCallId: "c-build", input },
    ctx,
  );
  assert.equal(input.triggerOnCompletion, false, "event.input is mutated in place");
  await emitBgRunResult(fake, ctx, { callId: "c-build", taskId: "t-build", name: "build", input });
  assert.equal(wakeMessages(fake).length, 0);

  const endedAt = clock.nowMs;
  fake.emitTerminal(terminalPayload("t-build", "completed", "build"));
  assert.equal(clock.nowMs, endedAt);
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.equal(
    wakes[0].message.content,
    "[XH_BG_WAKE] 1 background task finished: build (completed). See the notifications above.",
  );
  assert.equal(wakes[0].message.display, true);
  assert.deepEqual(wakes[0].message.details, {
    tasks: [{ id: "t-build", name: "build", status: "completed" }],
    stalls: [],

    coalescedMs: 0,
  });
  assert.equal(wakes[0].options.triggerTurn, true);
  assert.equal(wakes[0].options.deliverAs, "followUp");
  assert.equal(clock.timeoutCount, 0, "no merge-window timer for the only running task");
});

test("合并唤醒：两个任务在同一毫秒结束只发一条，details.tasks 两个都在", async () => {
  const { clock, fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  await startBgRun(fake, ctx, { callId: "c-build", taskId: "t-build", name: "build" });
  await startBgRun(fake, ctx, { callId: "c-test", taskId: "t-test", name: "test" });
  assert.equal(clock.timeoutCount, 0);

  const sameMs = clock.nowMs;
  fake.emitTerminal(terminalPayload("t-build", "completed", "build"));
  assert.equal(wakeMessages(fake).length, 0, "test is still running, so the window opens");
  assert.equal(clock.timeoutCount, 1);
  fake.emitTerminal(terminalPayload("t-test", "failed", "test"));
  assert.equal(clock.nowMs, sameMs, "both terminal events happened in the same fake millisecond");

  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.equal(
    wakes[0].message.content,
    "[XH_BG_WAKE] 2 background tasks finished: test (failed), build (completed). See the notifications above.",
  );
  assert.deepEqual(wakes[0].message.details, {
    tasks: [
      { id: "t-test", name: "test", status: "failed" },
      { id: "t-build", name: "build", status: "completed" },
    ],
    stalls: [],

    coalescedMs: 0,
  });
  assert.equal(clock.timeoutCount, 0, "pending window timer cancelled when batch flushed");
});

test("合并唤醒：两个任务相隔 3 秒结束合并成一条", async () => {
  const { clock, fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  await startBgRun(fake, ctx, { callId: "c-a", taskId: "t-a", name: "build" });
  await startBgRun(fake, ctx, { callId: "c-b", taskId: "t-b", name: "test" });

  fake.emitTerminal(terminalPayload("t-a", "completed", "build"));
  assert.equal(wakeMessages(fake).length, 0);
  clock.advance(3_000);
  assert.equal(wakeMessages(fake).length, 0, "still inside the merge window");
  fake.emitTerminal(terminalPayload("t-b", "failed", "test"));

  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.deepEqual(wakes[0].message.details, {
    tasks: [
      { id: "t-b", name: "test", status: "failed" },
      { id: "t-a", name: "build", status: "completed" },
    ],
    stalls: [],

    coalescedMs: 3_000,
  });
  assert.equal(
    wakes[0].message.content,
    "[XH_BG_WAKE] 2 background tasks finished: test (failed), build (completed). See the notifications above.",
  );
});

test("合并唤醒：两个任务相隔 8 秒结束发两条", async () => {
  const { clock, fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  await startBgRun(fake, ctx, { callId: "c-a", taskId: "t-a", name: "build" });
  await startBgRun(fake, ctx, { callId: "c-b", taskId: "t-b", name: "test" });

  fake.emitTerminal(terminalPayload("t-a", "completed", "build"));
  clock.advance(5_000);
  let wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.deepEqual(wakes[0].message.details, {
    tasks: [{ id: "t-a", name: "build", status: "completed" }],
    stalls: [],

    coalescedMs: 5_000,
  });

  clock.advance(3_000);
  assert.equal(wakeMessages(fake).length, 1);
  fake.emitTerminal(terminalPayload("t-b", "failed", "test"));
  wakes = wakeMessages(fake);
  assert.equal(wakes.length, 2);
  assert.deepEqual(wakes[1].message.details, {
    tasks: [{ id: "t-b", name: "test", status: "failed" }],
    stalls: [],

    coalescedMs: 0,
  });
});

test("合并唤醒：连续任务每隔 4 秒结束，合并窗口滑动但第一条不晚于首个结束后 15 秒", async () => {
  const { clock, fake, ctx } = setup({ env: { XH_BG_COALESCE_MS: "60000" } });
  await fake.emit("session_start", { type: "session_start" }, ctx);
  const names = ["a", "b", "c", "d", "e"];
  for (const name of names) {
    await startBgRun(fake, ctx, { callId: `c-${name}`, taskId: `t-${name}`, name });
  }
  const firstEnd = clock.nowMs;
  for (const name of names.slice(0, 4)) {
    fake.emitTerminal(terminalPayload(`t-${name}`, "completed", name));
    clock.advance(4_000);
  }
  let wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1, "e is still running, first batch flushed");
  assert.deepEqual(wakes[0].message.details.tasks.map((t: any) => t.id), ["t-a", "t-b", "t-c", "t-d"]);
  assert.equal(wakes[0].message.details.coalescedMs, 15_000);
  assert.ok(clock.nowMs - firstEnd <= 16_000);
  assert.ok(wakes[0].message.details.coalescedMs <= 15_000);

  fake.emitTerminal(terminalPayload("t-e", "completed", "e"));
  wakes = wakeMessages(fake);
  assert.equal(wakes.length, 2);
  assert.deepEqual(wakes[1].message.details, {
    tasks: [{ id: "t-e", name: "e", status: "completed" }],
    stalls: [],

    coalescedMs: 0,
  });
});

test("合并唤醒：模型显式传 triggerOnCompletion:false 不接管，乱序结果仍按 toolCallId 对上任务", async () => {
  const { clock, fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);

  const inputAuto = bgRunInput("auto");
  const inputManual = bgRunInput("manual", { triggerOnCompletion: false });
  await emitBgRunCall(fake, ctx, { callId: "c-auto", name: "auto", input: inputAuto });
  await emitBgRunCall(fake, ctx, { callId: "c-manual", name: "manual", input: inputManual });
  assert.equal(inputAuto.triggerOnCompletion, false, "omitted trigger is taken over");
  assert.equal(inputManual.triggerOnCompletion, false, "explicit false stays false without takeover");

  // Results arrive in reverse order; matching goes through toolCallId.
  await emitBgRunResult(fake, ctx, { callId: "c-manual", taskId: "t-manual", name: "manual", input: inputManual });
  await emitBgRunResult(fake, ctx, { callId: "c-auto", taskId: "t-auto", name: "auto", input: inputAuto });

  fake.emitTerminal(terminalPayload("t-manual", "completed", "manual"));
  clock.advance(20_000);
  assert.equal(wakeMessages(fake).length, 0, "the non-taken-over task never triggers xh_bg_wake");

  fake.emitTerminal(terminalPayload("t-auto", "completed", "auto"));
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.deepEqual(wakes[0].message.details, {
    tasks: [{ id: "t-auto", name: "auto", status: "completed" }],
    stalls: [],

    coalescedMs: 0,
  });
});

test("合并唤醒：未接管任务也计入其他运行中任务，结束时只清自己不发唤醒", async () => {
  const { clock, fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  await startBgRun(fake, ctx, { callId: "c-a", taskId: "t-a", name: "auto" });
  const manualInput = await emitBgRunCall(fake, ctx, {
    callId: "c-m",
    name: "manual",
    input: bgRunInput("manual", { triggerOnCompletion: false }),
  });
  await emitBgRunResult(fake, ctx, { callId: "c-m", taskId: "t-m", name: "manual", input: manualInput });

  fake.emitTerminal(terminalPayload("t-a", "completed", "auto"));
  assert.equal(wakeMessages(fake).length, 0, "manual is still running, so the window opens");
  assert.equal(clock.timeoutCount, 1);
  clock.advance(2_000);
  fake.emitTerminal(terminalPayload("t-m", "completed", "manual"));
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.deepEqual(wakes[0].message.details, {
    tasks: [{ id: "t-a", name: "auto", status: "completed" }],
    stalls: [],

    coalescedMs: 2_000,
  });
});

test("合并唤醒：XH_BG_COALESCE=off 时 tool_call 不改参数，也不发 xh_bg_wake", async () => {
  const { clock, fake, ctx } = setup({ env: { XH_BG_COALESCE: "off" } });
  await fake.emit("session_start", { type: "session_start" }, ctx);
  const inputA = bgRunInput("shell-a");
  const inputB = bgRunInput("shell-b", { triggerOnCompletion: true });
  await emitBgRunCall(fake, ctx, { callId: "c-a", name: "shell-a", input: inputA });
  await emitBgRunCall(fake, ctx, { callId: "c-b", name: "shell-b", input: inputB });
  assert.equal(Object.prototype.hasOwnProperty.call(inputA, "triggerOnCompletion"), false);
  assert.equal(inputA.triggerOnCompletion, undefined);
  assert.equal(inputB.triggerOnCompletion, true);

  await emitBgRunResult(fake, ctx, { callId: "c-a", taskId: "t-a", name: "shell-a", input: inputA });
  await emitBgRunResult(fake, ctx, { callId: "c-b", taskId: "t-b", name: "shell-b", input: inputB });
  fake.emitTerminal(terminalPayload("t-a", "completed", "shell-a"));
  fake.emitTerminal(terminalPayload("t-b", "completed", "shell-b"));
  clock.advance(60_000);
  assert.equal(wakeMessages(fake).length, 0);
  assert.equal(clock.timeoutCount, 0);
});

test("合并唤醒：tool_call 接管抛异常（冻结 input）时捕获，并在任务结束时退回立即唤醒", async () => {
  const { clock, fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);

  const frozenInput = Object.freeze({ command: "echo frozen", name: "frozen", isAgent: false });
  const callEvent = { type: "tool_call", toolName: "bg_run", toolCallId: "c-frozen", input: frozenInput };
  await fake.emit("tool_call", callEvent, ctx); // must not throw and must not block tool execution
  assert.equal(frozenInput.triggerOnCompletion, undefined);
  await emitBgRunResult(fake, ctx, { callId: "c-frozen", taskId: "t-frozen", name: "frozen", input: frozenInput });
  await startBgRun(fake, ctx, { callId: "c-other", taskId: "t-other", name: "other" });

  fake.emitTerminal(terminalPayload("t-frozen", "completed", "frozen"));
  let wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1, "degraded takeover wakes immediately even while another task runs");
  assert.deepEqual(wakes[0].message.details, {
    tasks: [{ id: "t-frozen", name: "frozen", status: "completed" }],
    stalls: [],

    coalescedMs: 0,
  });

  fake.emitTerminal(terminalPayload("t-other", "completed", "other"));
  wakes = wakeMessages(fake);
  assert.equal(wakes.length, 2);
  assert.deepEqual(wakes[1].message.details.tasks, [{ id: "t-other", name: "other", status: "completed" }]);
});

test("合并唤醒：合并计时器调度抛异常时退回立即唤醒", async () => {
  const fakeClock = createFakeClock();
  const fake = createFakePi();
  const branch: any[] = [];
  const { ctx } = createCtx(branch);
  let timerAttempts = 0;
  createXhResilience(fake.pi, {
    ...fakeClock.deps,
    env: {},
    statFile: () => null,
    setTimeout: () => {
      timerAttempts += 1;
      throw new Error("injected timer loss");
    },
  });
  await fake.emit("session_start", { type: "session_start" }, ctx);
  await startBgRun(fake, ctx, { callId: "c-1", taskId: "t-1", name: "build" });
  await startBgRun(fake, ctx, { callId: "c-2", taskId: "t-2", name: "test" });

  fake.emitTerminal(terminalPayload("t-1", "completed", "build"));
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.deepEqual(wakes[0].message.details, {
    tasks: [{ id: "t-1", name: "build", status: "completed" }],
    stalls: [],

    coalescedMs: 0,
  });
  assert.equal(timerAttempts, 1, "scheduling the coalesce timer was attempted and failed");
  assert.equal(fakeClock.clock.timeoutCount, 0);
});

test("合并唤醒：结束事件负载读取抛异常时也退回立即唤醒", async () => {
  const { fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  await startBgRun(fake, ctx, { callId: "c-bad", taskId: "t-bad", name: "bad" });
  const badPayload: any = {};
  Object.defineProperty(badPayload, "task", {
    enumerable: true,
    get() {
      throw new Error("injected payload failure");
    },
  });
  fake.emitTerminal(badPayload);
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.deepEqual(wakes[0].message.details, {
    tasks: [{ id: "t-bad", name: "bad", status: "failed" }],
    stalls: [],

    coalescedMs: 0,
  });
});

test("看门狗：模型输出中到阈值不发、暂存；agent_settled 时仍卡着才发", async () => {
  const { clock, fake, ctx } = setup({ env: { XH_BG_STALL_MINUTES: "1" } });
  await fake.emit("session_start", { type: "session_start" }, ctx);
  let idle = false;
  ctx.isIdle = () => idle;
  await fake.emit(
    "tool_result",
    {
      type: "tool_result",
      toolName: "bg_run",
      toolCallId: "c-w",
      isError: false,
      input: {},
      content: [],
      details: { task: { id: "w1", name: "长任务", outputPath: "w.log", status: "running", isAgent: false } },
    },
    ctx,
  );
  assert.equal(clock.intervalCount, 1);
  clock.advance(60_000);
  assert.equal(fake.messages.length, 0, "model is streaming: nothing queued at the threshold");
  assert.equal(clock.intervalCount, 1);
  clock.advance(30_000);
  assert.equal(fake.messages.length, 0, "still streaming: stays staged");

  idle = true;
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  const stalls = fake.messages.filter(
    (entry: any) =>
      entry.message.customType === "xh_bg_wake" &&
      Array.isArray(entry.message.details?.stalls) &&
      entry.message.details.stalls.length > 0,
  );
  assert.equal(stalls.length, 1);
  assert.equal(
    stalls[0].message.content,
    "[XH_BG_WAKE] 1 background task may be stalled: 长任务 (no output for 1m, may be stuck). See the notifications above.",
  );
  assert.deepEqual(stalls[0].message.details, {
    tasks: [],
    stalls: [
      {
        taskId: "w1",
        name: "长任务",
        minutes: 1,
        silentMs: 60_000,
        thresholdMs: 60_000,
        outputPath: path.resolve("X:\\proj", "w.log"),
      },
    ],
    coalescedMs: 30_000,
  });
  assert.equal(stalls[0].options.triggerTurn, true);
  assert.equal(stalls[0].options.deliverAs, "followUp");

  clock.advance(300_000);
  assert.equal(
    fake.messages.filter(
      (entry: any) =>
        entry.message.customType === "xh_bg_wake" &&
        Array.isArray(entry.message.details?.stalls) &&
        entry.message.details.stalls.length > 0,
    ).length,
    1,
  );
});

test("看门狗：模型输出中暂存的消息，任务在 agent_settled 前已结束就丢弃", async () => {
  const { clock, fake, ctx } = setup({ env: { XH_BG_STALL_MINUTES: "1" } });
  await fake.emit("session_start", { type: "session_start" }, ctx);
  ctx.isIdle = () => false;
  await fake.emit(
    "tool_result",
    {
      type: "tool_result",
      toolName: "bg_run",
      toolCallId: "c-w",
      isError: false,
      input: {},
      content: [],
      details: { task: { id: "w2", name: "短命任务", outputPath: "w2.log", status: "running", isAgent: false } },
    },
    ctx,
  );
  clock.advance(60_000);
  assert.equal(fake.messages.length, 0, "staged while streaming");
  fake.emitTerminal(terminalPayload("w2", "completed", "短命任务"));
  assert.equal(clock.intervalCount, 0);
  ctx.isIdle = () => true;
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  assert.equal(fake.messages.length, 0, "stale report discarded");
  clock.advance(600_000);
  assert.equal(fake.messages.length, 0);
});

test("合并唤醒：会话关闭时清掉所有计时器（续跑、看门狗、合并窗口）", async () => {
  const { clock, branch, fake, ctx } = setup({ env: { XH_BG_STALL_MINUTES: "1" } });
  await fake.emit("session_start", { type: "session_start" }, ctx);
  await startBgRun(fake, ctx, { callId: "c-1", taskId: "t-1", name: "build" });
  await startBgRun(fake, ctx, { callId: "c-2", taskId: "t-2", name: "test" });
  assert.equal(clock.intervalCount, 1);

  fake.emitTerminal(terminalPayload("t-1", "completed", "build"));
  assert.equal(clock.timeoutCount, 1, "coalesce window timer is pending");
  assert.equal(wakeMessages(fake).length, 0);

  pushError(branch, "Connection error.", clock.nowMs);
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  assert.equal(clock.timeoutCount, 2, "resume timer + coalesce timer");
  assert.ok(clock.unrefCount >= 3, "watchdog, resume and coalesce timers are unref()ed");

  await fake.emit("session_shutdown", { type: "session_shutdown", reason: "quit" }, ctx);
  assert.equal(clock.timeoutCount, 0);
  assert.equal(clock.intervalCount, 0);
  const before = fake.messages.length;
  clock.advance(1_000_000);
  assert.equal(fake.messages.length, before);
  assert.equal(wakeMessages(fake).length, 0);
});

test("合并唤醒：会话恢复后从已有 xh_bg_wake 推算，已发过的不重发，运行中任务结束后只唤醒一次", async () => {
  const ts = 1_800_000_000_000;
  const { clock, branch, fake, ctx } = setup({ start: ts });
  pushBgRun(
    branch,
    { id: "done1", name: "已唤醒任务", outputPath: ".pi\\tasks\\done1.output", status: "running", isAgent: false, triggerOnCompletion: false },
    ts - 20_000,
  );
  pushNotification(branch, { id: "done1", name: "已唤醒任务", status: "completed" }, ts - 10_000);
  pushCustomMessage(
    branch,
    "xh_bg_wake",
    "[XH_BG_WAKE] 1 background task finished: 已唤醒任务 (completed). See the notifications above.",
    { tasks: [{ id: "done1", name: "已唤醒任务", status: "completed" }], coalescedMs: 0 },
    ts - 9_000,
  );
  // Already-woken task even without a notification entry (e.g. notifyOnCompletion:false).
  pushBgRun(
    branch,
    { id: "done2", name: "无通知任务", outputPath: ".pi\\tasks\\done2.output", status: "running", isAgent: false, triggerOnCompletion: false },
    ts - 8_000,
  );
  pushCustomMessage(
    branch,
    "xh_bg_wake",
    "[XH_BG_WAKE] 1 background task finished: 无通知任务 (completed). See the notifications above.",
    { tasks: [{ id: "done2", name: "无通知任务", status: "completed" }], coalescedMs: 0 },
    ts - 7_000,
  );
  // A taken-over task that is still running when the session restores.
  pushBgRun(
    branch,
    { id: "live", name: "进行中任务", outputPath: ".pi\\tasks\\live.output", status: "running", isAgent: false, triggerOnCompletion: false },
    ts - 5_000,
  );

  await fake.emit("session_start", { type: "session_start" }, ctx);
  assert.equal(clock.intervalCount, 1, "only the live task is watched");
  assert.equal(clock.timeoutCount, 0);
  assert.equal(wakeMessages(fake).length, 0, "restore itself never sends a wake");

  fake.emitTerminal(terminalPayload("done1", "completed", "已唤醒任务"));
  fake.emitTerminal(terminalPayload("done2", "completed", "无通知任务"));
  clock.advance(20_000);
  assert.equal(wakeMessages(fake).length, 0, "already-sent xh_bg_wake is not re-sent");

  fake.emitTerminal(terminalPayload("live", "failed", "进行中任务"));
  let wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.deepEqual(wakes[0].message.details, {
    tasks: [{ id: "live", name: "进行中任务", status: "failed" }],
    stalls: [],

    coalescedMs: 0,
  });
  fake.emitTerminal(terminalPayload("live", "failed", "进行中任务"));
  clock.advance(20_000);
  wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1, "duplicate terminal event does not resend");
});

// ---------------------------------------------------------------------------
// Rework: guidance rewrite + busy-deferred wake re-check
// ---------------------------------------------------------------------------

const GUIDANCE_DISABLED_TEXT = [
  "Terminal notification: enabled.",
  "Automatic follow-up turn: disabled. The terminal notification will be delivered, but it will not start an agent turn.",
  "Next action: automatic wake-up was explicitly disabled; use bg_status/bg_logs only when deliberate monitoring is required, without tight polling.",
].join("\n");

const GUIDANCE_ENABLED_TEXT = [
  "Terminal notification: enabled.",
  "Automatic follow-up turn: enabled.",
  "Next action: do not poll or sleep merely to wait; continue only independent useful work, otherwise end this turn and wait for <background-task-notification>.",
].join("\n");

function bgRunReceiptContent(taskId: string, name: string, guidance = GUIDANCE_DISABLED_TEXT) {
  return [
    {
      type: "text",
      text: `Started background task ${name} (${taskId})\nStatus: running\nPID: 4242\nOutput: .pi/tasks/${taskId}.output\n${guidance}`,
    },
  ];
}

function bgRunReceiptDetails(taskId: string, name: string, triggerOnCompletion = false) {
  return {
    task: {
      id: taskId,
      name,
      outputPath: `${taskId}.log`,
      status: "running",
      isAgent: false,
      notifyOnCompletion: true,
      triggerOnCompletion,
    },
  };
}

test("返工：接管成功的 bg_run 结果替换两行指引，其余文字与图片块原样，details 不动", async () => {
  const { fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  await emitBgRunCall(fake, ctx, { callId: "c-rewrite", name: "build" });
  const originalText = bgRunReceiptContent("t-rewrite", "build")[0].text;
  const imageBlock = { type: "image", data: "aGVsbG8=", mimeType: "image/png" };
  const otherText = { type: "text", text: "Other text stays untouched." };
  const content = [{ type: "text", text: originalText }, imageBlock, otherText];
  const details = bgRunReceiptDetails("t-rewrite", "build");
  const result = await fake.emit(
    "tool_result",
    {
      type: "tool_result",
      toolName: "bg_run",
      toolCallId: "c-rewrite",
      isError: false,
      input: {},
      content,
      details,
    },
    ctx,
  );
  assert.ok(result && Array.isArray(result.content));
  assert.deepEqual(Object.keys(result), ["content"], "handler returns only content, never details");
  assert.equal(result.content.length, 3);
  assert.equal(
    result.content[0].text,
    `Started background task build (t-rewrite)\nStatus: running\nPID: 4242\nOutput: .pi/tasks/t-rewrite.output\n${GUIDANCE_ENABLED_TEXT}`,
  );
  assert.equal(result.content[0].text.includes("Automatic follow-up turn: disabled. The terminal notification will be delivered, but it will not start an agent turn."), false);
  assert.equal(result.content[0].text.includes("Next action: automatic wake-up was explicitly disabled; use bg_status/bg_logs only when deliberate monitoring is required, without tight polling."), false);
  assert.equal(result.content[1], imageBlock);
  assert.equal(result.content[2], otherText);
  assert.equal(content[0].text, originalText, "original event content is not mutated");
});

test("返工：改写只认完整两行，保留 CRLF，非文本块原样", () => {
  const oldLine = "Automatic follow-up turn: disabled. The terminal notification will be delivered, but it will not start an agent turn.";
  const oldAction = "Next action: automatic wake-up was explicitly disabled; use bg_status/bg_logs only when deliberate monitoring is required, without tight polling.";
  const newLine = "Automatic follow-up turn: enabled.";
  const newAction = "Next action: do not poll or sleep merely to wait; continue only independent useful work, otherwise end this turn and wait for <background-task-notification>.";
  const image = { type: "image", data: "eA==", mimeType: "image/png" };
  const out = rewriteBgRunCompletionGuidance([
    { type: "text", text: `head\r\n${oldLine}\r\n${oldAction}\r\ntail` },
    image,
  ]);
  assert.ok(out);
  assert.equal(out[0].text, `head\r\n${newLine}\r\n${newAction}\r\ntail`);
  assert.equal(out[1], image);
  assert.equal(rewriteBgRunCompletionGuidance([{ type: "text", text: `head\n${oldLine}\ntail` }]), undefined);
  assert.equal(rewriteBgRunCompletionGuidance([{ type: "text", text: `head\n${oldAction}\ntail` }]), undefined);
  assert.equal(rewriteBgRunCompletionGuidance([image]), undefined);
  assert.equal(rewriteBgRunCompletionGuidance("nope"), undefined);
});

test("返工：降级接管、模型显式 false、XH_BG_COALESCE=off 的 bg_run 结果不改写", async () => {
  // Degraded takeover: frozen input makes the triggerOnCompletion mutation fail.
  {
    const { fake, ctx } = setup();
    await fake.emit("session_start", { type: "session_start" }, ctx);
    const frozen = Object.freeze({ command: "echo frozen", name: "frozen", isAgent: false });
    await fake.emit("tool_call", { type: "tool_call", toolName: "bg_run", toolCallId: "c-degraded", input: frozen }, ctx);
    const result = await fake.emit(
      "tool_result",
      {
        type: "tool_result",
        toolName: "bg_run",
        toolCallId: "c-degraded",
        isError: false,
        input: {},
        content: bgRunReceiptContent("t-degraded", "frozen"),
        details: bgRunReceiptDetails("t-degraded", "frozen", true),
      },
      ctx,
    );
    assert.equal(result, undefined, "degraded takeover must not rewrite the receipt");
  }
  // Model explicitly opted out with triggerOnCompletion:false.
  {
    const { fake, ctx } = setup();
    await fake.emit("session_start", { type: "session_start" }, ctx);
    const input = await emitBgRunCall(fake, ctx, {
      callId: "c-manual",
      name: "manual",
      input: bgRunInput("manual", { triggerOnCompletion: false }),
    });
    assert.equal(input.triggerOnCompletion, false);
    const result = await fake.emit(
      "tool_result",
      {
        type: "tool_result",
        toolName: "bg_run",
        toolCallId: "c-manual",
        isError: false,
        input: {},
        content: bgRunReceiptContent("t-manual", "manual"),
        details: bgRunReceiptDetails("t-manual", "manual", false),
      },
      ctx,
    );
    assert.equal(result, undefined, "explicit opt-out must not rewrite the receipt");
  }
  // Coalescing disabled.
  {
    const { fake, ctx } = setup({ env: { XH_BG_COALESCE: "off" } });
    await fake.emit("session_start", { type: "session_start" }, ctx);
    const input = await emitBgRunCall(fake, ctx, { callId: "c-off", name: "shell" });
    assert.equal(input.triggerOnCompletion, undefined);
    const result = await fake.emit(
      "tool_result",
      {
        type: "tool_result",
        toolName: "bg_run",
        toolCallId: "c-off",
        isError: false,
        input: {},
        content: bgRunReceiptContent("t-off", "shell"),
        details: bgRunReceiptDetails("t-off", "shell", true),
      },
      ctx,
    );
    assert.equal(result, undefined, "XH_BG_COALESCE=off must not rewrite the receipt");
  }
});

test("返工：结果文本没有那两行（上游改文案）时原样不动，不报错", async () => {
  const { clock, fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  await emitBgRunCall(fake, ctx, { callId: "c-changed", name: "build" });
  const changedText = [
    "Started background task build (t-changed)",
    "Status: running",
    "Terminal notification: enabled.",
    "Automatic follow-up turn: disabled. (upstream wording changed)",
    "Next action: whatever upstream says now.",
  ].join("\n");
  const result = await fake.emit(
    "tool_result",
    {
      type: "tool_result",
      toolName: "bg_run",
      toolCallId: "c-changed",
      isError: false,
      input: {},
      content: [{ type: "text", text: changedText }],
      details: bgRunReceiptDetails("t-changed", "build"),
    },
    ctx,
  );
  assert.equal(result, undefined);
  assert.equal(clock.intervalCount, 1, "rest of tool_result handling (watchdog) still runs");
});

test("返工：模型运行中任务结束不立即发；agent_settled 时通知后已有 assistant 就丢弃", async () => {
  const { clock, branch, fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  ctx.isIdle = () => false;
  await startBgRun(fake, ctx, { callId: "c-busy", taskId: "t-busy", name: "build" });
  fake.emitTerminal(terminalPayload("t-busy", "completed", "build"));
  assert.equal(wakeMessages(fake).length, 0, "model is running: wake must be deferred");
  assert.equal(clock.timeoutCount, 0);

  const ts = clock.nowMs;
  pushNotification(branch, { id: "t-busy", name: "build", status: "completed" }, ts - 10);
  pushAssistant(branch, { stopReason: "stop" }, ts - 5);
  ctx.isIdle = () => true;
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  assert.equal(wakeMessages(fake).length, 0, "assistant message after the notification means the model already saw it");
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  assert.equal(wakeMessages(fake).length, 0);
});

test("返工：延迟批次在 settle 时通知后没有 assistant 才发，并且只发一次", async () => {
  const { clock, branch, fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  ctx.isIdle = () => false;
  await startBgRun(fake, ctx, { callId: "c-busy", taskId: "t-busy", name: "build" });
  fake.emitTerminal(terminalPayload("t-busy", "completed", "build"));
  assert.equal(wakeMessages(fake).length, 0);
  clock.advance(2_000);
  assert.equal(wakeMessages(fake).length, 0, "still running: stays deferred");

  pushNotification(branch, { id: "t-busy", name: "build", status: "completed" }, clock.nowMs - 1_500);
  ctx.isIdle = () => true;
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.deepEqual(wakes[0].message.details, {
    tasks: [{ id: "t-busy", name: "build", status: "completed" }],
    stalls: [],

    coalescedMs: 2_000,
  });
  assert.equal(wakes[0].options.triggerTurn, true);
  assert.equal(wakes[0].options.deliverAs, "followUp");

  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  assert.equal(wakeMessages(fake).length, 1, "deferred batch is cleared after sending, never resent");
});

test("返工：延迟批次 settle 时分支里找不到该任务的通知条目，一律照发", async () => {
  const { fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  ctx.isIdle = () => false;
  await startBgRun(fake, ctx, { callId: "c-busy", taskId: "t-busy", name: "build" });
  fake.emitTerminal(terminalPayload("t-busy", "completed", "build"));
  assert.equal(wakeMessages(fake).length, 0);
  ctx.isIdle = () => true;
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.deepEqual(wakes[0].message.details.tasks, [{ id: "t-busy", name: "build", status: "completed" }]);
});

test("返工：两个任务一个已被模型看过、一个没看过，唤醒只列没看过的那个", async () => {
  const { clock, branch, fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  ctx.isIdle = () => false;
  await startBgRun(fake, ctx, { callId: "c-a", taskId: "t-a", name: "build" });
  await startBgRun(fake, ctx, { callId: "c-b", taskId: "t-b", name: "test" });

  const endedAt = clock.nowMs;
  fake.emitTerminal(terminalPayload("t-a", "completed", "build"));
  assert.equal(wakeMessages(fake).length, 0);
  assert.equal(clock.timeoutCount, 1, "coalesce window opened while test is still running");
  fake.emitTerminal(terminalPayload("t-b", "failed", "test"));
  assert.equal(wakeMessages(fake).length, 0, "window flush while busy defers both tasks");
  assert.equal(clock.timeoutCount, 0);

  pushNotification(branch, { id: "t-a", name: "build", status: "completed" }, endedAt - 30);
  pushAssistant(branch, { stopReason: "stop" }, endedAt - 20);
  pushNotification(branch, { id: "t-b", name: "test", status: "failed" }, endedAt - 10);
  clock.advance(1_000);
  ctx.isIdle = () => true;
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);

  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.deepEqual(wakes[0].message.details, {
    tasks: [{ id: "t-b", name: "test", status: "failed" }],
    stalls: [],

    coalescedMs: 1_000,
  });
  assert.equal(
    wakes[0].message.content,
    "[XH_BG_WAKE] 1 background task finished: test (failed). See the notifications above.",
  );
});

test("返工：agent_settled 之前又有新任务结束，并进暂存批次一起复查", async () => {
  const { clock, branch, fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  ctx.isIdle = () => false;
  await startBgRun(fake, ctx, { callId: "c-a", taskId: "t-a", name: "first" });
  const firstEnd = clock.nowMs;
  fake.emitTerminal(terminalPayload("t-a", "completed", "first"));
  assert.equal(wakeMessages(fake).length, 0, "first task is deferred while the model runs");

  clock.advance(1_000);
  await startBgRun(fake, ctx, { callId: "c-b", taskId: "t-b", name: "second" });
  const secondEnd = clock.nowMs;
  fake.emitTerminal(terminalPayload("t-b", "completed", "second"));
  assert.equal(wakeMessages(fake).length, 0, "second task joins the deferred batch");
  assert.equal(clock.timeoutCount, 0);

  pushNotification(branch, { id: "t-a", name: "first", status: "completed" }, firstEnd - 2);
  pushAssistant(branch, { stopReason: "stop" }, firstEnd - 1);
  pushNotification(branch, { id: "t-b", name: "second", status: "completed" }, secondEnd - 1);
  clock.advance(500);
  ctx.isIdle = () => true;
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);

  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.deepEqual(wakes[0].message.details, {
    tasks: [{ id: "t-b", name: "second", status: "completed" }],
    stalls: [],

    coalescedMs: 500,
  });
});

test("返工：空闲时任务结束仍与之前一致，立即发 xh_bg_wake", async () => {
  const { clock, fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  await startBgRun(fake, ctx, { callId: "c-idle", taskId: "t-idle", name: "build" });
  fake.emitTerminal(terminalPayload("t-idle", "completed", "build"));
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.deepEqual(wakes[0].message.details, {
    tasks: [{ id: "t-idle", name: "build", status: "completed" }],
    stalls: [],

    coalescedMs: 0,
  });
  assert.equal(clock.timeoutCount, 0);
});

test("返工：拿不到 ctx.isIdle（老版本宿主）时保持立即发送", async () => {
  const { fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  ctx.isIdle = undefined;
  await startBgRun(fake, ctx, { callId: "c-old", taskId: "t-old", name: "build" });
  fake.emitTerminal(terminalPayload("t-old", "completed", "build"));
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.deepEqual(wakes[0].message.details.tasks, [{ id: "t-old", name: "build", status: "completed" }]);
});

test("返工：会话关闭时清空暂存批次，之后不会再发", async () => {
  const { clock, fake, ctx } = setup();
  await fake.emit("session_start", { type: "session_start" }, ctx);
  ctx.isIdle = () => false;
  await startBgRun(fake, ctx, { callId: "c-shutdown", taskId: "t-shutdown", name: "build" });
  fake.emitTerminal(terminalPayload("t-shutdown", "completed", "build"));
  assert.equal(wakeMessages(fake).length, 0);
  await fake.emit("session_shutdown", { type: "session_shutdown", reason: "quit" }, ctx);
  ctx.isIdle = () => true;
  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  clock.advance(60_000);
  assert.equal(wakeMessages(fake).length, 0);
});

test("返工：恢复时重建暂存批次，已看过与已唤醒的丢弃，未看过的在 settle 时发", async () => {
  const ts = 1_800_000_000_000;
  const { branch, fake, ctx, clock } = setup({ start: ts });
  pushBgRun(branch, { id: "t-seen", name: "已看任务", outputPath: ".pi\\tasks\\t-seen.output", status: "running", isAgent: false, triggerOnCompletion: false }, ts - 50_000);
  pushBgRun(branch, { id: "t-unseen", name: "未看任务", outputPath: ".pi\\tasks\\t-unseen.output", status: "running", isAgent: false, triggerOnCompletion: false }, ts - 49_000);
  pushBgRun(branch, { id: "t-woken", name: "已唤醒任务", outputPath: ".pi\\tasks\\t-woken.output", status: "running", isAgent: false, triggerOnCompletion: false }, ts - 48_000);
  pushNotification(branch, { id: "t-seen", name: "已看任务", status: "completed" }, ts - 40_000);
  pushAssistant(branch, { stopReason: "stop" }, ts - 39_000);
  pushNotification(branch, { id: "t-unseen", name: "未看任务", status: "failed" }, ts - 38_000);
  pushNotification(branch, { id: "t-woken", name: "已唤醒任务", status: "completed" }, ts - 37_000);
  pushCustomMessage(
    branch,
    "xh_bg_wake",
    "[XH_BG_WAKE] 1 background task finished: 已唤醒任务 (completed). See the notifications above.",
    { tasks: [{ id: "t-woken", name: "已唤醒任务", status: "completed" }], coalescedMs: 0 },
    ts - 36_000,
  );

  await fake.emit("session_start", { type: "session_start" }, ctx);
  assert.equal(clock.intervalCount, 0);
  assert.equal(clock.timeoutCount, 1, "第八批：恢复后有待处理队列，安排一个 30 秒内的补发检查");
  assert.equal(wakeMessages(fake).length, 0, "restore rebuilds the deferred batch without sending immediately");

  await fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.deepEqual(wakes[0].message.details.tasks, [{ id: "t-unseen", name: "未看任务", status: "failed" }]);
});
