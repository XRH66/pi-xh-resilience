// 后台任务结束后合成一条唤醒。运行：node --test backgroundTasks.test.ts
import test from "node:test";
import assert from "node:assert/strict";
import { resolveCoalesceEnabled } from "./backgroundTasks.ts";
import { rewriteBgRunCompletionGuidance } from "./bgTaskInfo.ts";
import { START, setup, pushAssistant, pushError, pushCustomMessage, pushBgRun, pushNotification, startSession, settle, bgRunInput, terminalPayload, emitBgRunCall, emitBgRunResult, startBgRun, wakeMessages } from "./testKit.ts";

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

test("合并唤醒只有写 off 才关", () => {
  assert.equal(resolveCoalesceEnabled({}), true);
  assert.equal(resolveCoalesceEnabled({ XH_BG_COALESCE: "off" }), false);
  assert.equal(resolveCoalesceEnabled({ XH_BG_COALESCE: "OFF" }), false);
  assert.equal(resolveCoalesceEnabled({ XH_BG_COALESCE: "on" }), true);
});

test("接管任务自带的唤醒；只有一个任务时，结束就立即唤醒", async () => {
  const { clock, fake, ctx } = setup();
  await startSession(fake, ctx);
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

test("相隔 3 秒结束合成一条", async () => {
  const { clock, fake, ctx } = setup();
  await startSession(fake, ctx);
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

test("相隔 8 秒结束发两条", async () => {
  const { clock, fake, ctx } = setup();
  await startSession(fake, ctx);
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

test("每隔 4 秒结束一个：窗口往后推，但第一条不晚于头一个结束后 15 秒", async () => {
  const { clock, fake, ctx } = setup({ env: { XH_BG_COALESCE_MS: "60000" } });
  await startSession(fake, ctx);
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

test("模型明说不要唤醒的不接管；结果乱序回来也对得上任务", async () => {
  const { clock, fake, ctx } = setup();
  await startSession(fake, ctx);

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

test("没接管的任务也算在“还有任务在跑”里，它结束时不发唤醒", async () => {
  const { clock, fake, ctx } = setup();
  await startSession(fake, ctx);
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

test("关掉合并时不改参数，也不发唤醒", async () => {
  const { clock, fake, ctx } = setup({ env: { XH_BG_COALESCE: "off" } });
  await startSession(fake, ctx);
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

test("没有调用编号时不接管，保留原来的唤醒", async () => {
  const { fake, ctx } = setup();
  await startSession(fake, ctx);
  const input = bgRunInput("x");
  await fake.emit("tool_call", { type: "tool_call", toolName: "bg_run", toolCallId: "", input }, ctx);
  assert.equal(input.triggerOnCompletion, undefined);
});

test("结束事件早于启动结果到达，仍只唤醒一次", async () => {
  const { fake, ctx } = setup();
  await startSession(fake, ctx);
  const input = await emitBgRunCall(fake, ctx, { callId: "c1", name: "fast" });
  fake.emitTerminal(terminalPayload("t-fast", "completed", "fast"));
  await emitBgRunResult(fake, ctx, { callId: "c1", taskId: "t-fast", name: "fast", input });
  fake.emitTerminal(terminalPayload("t-fast", "completed", "fast"));
  assert.equal(wakeMessages(fake).length, 1);
});

test("接管后启动失败：不留下悬着的任务，另一个结束时立即唤醒", async () => {
  const { clock, fake, ctx } = setup();
  await startSession(fake, ctx);
  await startBgRun(fake, ctx, { callId: "ok", taskId: "t-ok", name: "ok" });
  const badInput = await emitBgRunCall(fake, ctx, { callId: "bad", name: "bad" });
  await fake.emit("tool_result", { type: "tool_result", toolName: "bg_run", toolCallId: "bad", isError: true, input: badInput, content: [{ type: "text", text: "spawn failed" }], details: {} }, ctx);
  fake.emitTerminal(terminalPayload("t-ok", "completed", "ok"));
  assert.equal(wakeMessages(fake).length, 1);
  assert.equal(clock.timeoutCount, 0);
});

test("接管时出错：任务结束后退回立即唤醒", async () => {
  const { clock, fake, ctx } = setup();
  await startSession(fake, ctx);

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

test("安排计时器时出错：退回立即唤醒", async () => {
  let timerAttempts = 0;
  const { clock, fake, ctx } = setup({
    setTimeout: () => {
      timerAttempts += 1;
      throw new Error("injected timer loss");
    },
  });
  await startSession(fake, ctx);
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
  assert.equal(clock.timeoutCount, 0);
});

test("读结束事件时出错：也退回立即唤醒", async () => {
  const { fake, ctx } = setup();
  await startSession(fake, ctx);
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

test("会话关闭时清掉所有计时器", async () => {
  const { clock, branch, fake, ctx } = setup({ env: { XH_BG_STALL_MINUTES: "1" } });
  await startSession(fake, ctx);
  await startBgRun(fake, ctx, { callId: "c-1", taskId: "t-1", name: "build" });
  await startBgRun(fake, ctx, { callId: "c-2", taskId: "t-2", name: "test" });
  assert.equal(clock.intervalCount, 1);

  fake.emitTerminal(terminalPayload("t-1", "completed", "build"));
  assert.equal(clock.timeoutCount, 1, "coalesce window timer is pending");
  assert.equal(wakeMessages(fake).length, 0);

  pushError(branch, "Connection error.", clock.nowMs);
  await settle(fake, ctx);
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

test("会话恢复后看得出哪些已经唤醒过，不重发；还在跑的结束后只唤醒一次", async () => {
  const { clock, branch, fake, ctx } = setup();
  pushBgRun(
    branch,
    { id: "done1", name: "已唤醒任务", outputPath: ".pi\\tasks\\done1.output", status: "running", isAgent: false, triggerOnCompletion: false },
    START - 20_000,
  );
  pushNotification(branch, { id: "done1", name: "已唤醒任务", status: "completed" }, START - 10_000);
  pushCustomMessage(
    branch,
    "xh_bg_wake",
    "[XH_BG_WAKE] 1 background task finished: 已唤醒任务 (completed). See the notifications above.",
    { tasks: [{ id: "done1", name: "已唤醒任务", status: "completed" }], coalescedMs: 0 },
    START - 9_000,
  );
  // Already-woken task even without a notification entry (e.g. notifyOnCompletion:false).
  pushBgRun(
    branch,
    { id: "done2", name: "无通知任务", outputPath: ".pi\\tasks\\done2.output", status: "running", isAgent: false, triggerOnCompletion: false },
    START - 8_000,
  );
  pushCustomMessage(
    branch,
    "xh_bg_wake",
    "[XH_BG_WAKE] 1 background task finished: 无通知任务 (completed). See the notifications above.",
    { tasks: [{ id: "done2", name: "无通知任务", status: "completed" }], coalescedMs: 0 },
    START - 7_000,
  );
  // A taken-over task that is still running when the session restores.
  pushBgRun(
    branch,
    { id: "live", name: "进行中任务", outputPath: ".pi\\tasks\\live.output", status: "running", isAgent: false, triggerOnCompletion: false },
    START - 5_000,
  );

  await startSession(fake, ctx);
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

test("接管成功后改写结果里那两行指引，其余文字和图片原样", async () => {
  const { fake, ctx } = setup();
  await startSession(fake, ctx);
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

test("只改写完整的两行，保留换行符，不碰非文本块", () => {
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

test("没接管成功、模型明说不要、关掉合并：结果都不改写", async () => {
  // Degraded takeover: frozen input makes the triggerOnCompletion mutation fail.
  {
    const { fake, ctx } = setup();
    await startSession(fake, ctx);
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
    await startSession(fake, ctx);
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
    await startSession(fake, ctx);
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

test("结果里没有那两行时原样不动", async () => {
  const { clock, fake, ctx } = setup();
  await startSession(fake, ctx);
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

test("存着的一批，模型没看过才发，只发一次", async () => {
  const { clock, branch, fake, ctx } = setup();
  await startSession(fake, ctx);
  ctx.isIdle = () => false;
  await startBgRun(fake, ctx, { callId: "c-busy", taskId: "t-busy", name: "build" });
  fake.emitTerminal(terminalPayload("t-busy", "completed", "build"));
  assert.equal(wakeMessages(fake).length, 0);
  clock.advance(2_000);
  assert.equal(wakeMessages(fake).length, 0, "still running: stays deferred");

  pushNotification(branch, { id: "t-busy", name: "build", status: "completed" }, clock.nowMs - 1_500);
  ctx.isIdle = () => true;
  await settle(fake, ctx);
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.deepEqual(wakes[0].message.details, {
    tasks: [{ id: "t-busy", name: "build", status: "completed" }],
    stalls: [],
    coalescedMs: 2_000,
  });
  assert.equal(wakes[0].options.triggerTurn, true);
  assert.equal(wakes[0].options.deliverAs, "followUp");

  await settle(fake, ctx);
  assert.equal(wakeMessages(fake).length, 1, "deferred batch is cleared after sending, never resent");
});

test("一个看过、一个没看过：只写没看过的", async () => {
  const { clock, branch, fake, ctx } = setup();
  await startSession(fake, ctx);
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
  await settle(fake, ctx);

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

test("不知道模型是否空闲（老版本 Pi）时立即发", async () => {
  const { fake, ctx } = setup();
  await startSession(fake, ctx);
  ctx.isIdle = undefined;
  await startBgRun(fake, ctx, { callId: "c-old", taskId: "t-old", name: "build" });
  fake.emitTerminal(terminalPayload("t-old", "completed", "build"));
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.deepEqual(wakes[0].message.details.tasks, [{ id: "t-old", name: "build", status: "completed" }]);
});

test("会话关闭时存着的一批清空，之后不再发", async () => {
  const { clock, fake, ctx } = setup();
  await startSession(fake, ctx);
  ctx.isIdle = () => false;
  await startBgRun(fake, ctx, { callId: "c-shutdown", taskId: "t-shutdown", name: "build" });
  fake.emitTerminal(terminalPayload("t-shutdown", "completed", "build"));
  assert.equal(wakeMessages(fake).length, 0);
  await fake.emit("session_shutdown", { type: "session_shutdown", reason: "quit" }, ctx);
  ctx.isIdle = () => true;
  await settle(fake, ctx);
  clock.advance(60_000);
  assert.equal(wakeMessages(fake).length, 0);
});
