// 什么时候唤醒模型、一次带上哪些事。运行：node --test arbiter.test.ts
import test from "node:test";
import assert from "node:assert/strict";
import * as path from "node:path";
import { START, setup, readState, pushAssistant, pushError, pushUser, pushCustomMessage, pushCustomEntry, pushNotification, pushAsk, startSession, settle, terminalPayload, startBgRun, emitRunningToolResult, wakeMessages, resumeMessages } from "./testKit.ts";

test("任务结束时模型还在跑：不开新轮，轮次边界只发一条，失败和超时排在正常完成前", async () => {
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
  await settle(fake, ctx);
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
  await settle(fake, ctx);
  state = readState(root);
  assert.equal(state.finalSettled, true);
  assert.equal(state.lastSettledAt, clock.nowMs);
});

test("一个任务结束的同时另一个疑似卡住：合成一条，按失败、疑似卡住、正常完成排", async () => {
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
  await settle(fake, ctx);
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

test("报了疑似卡住，复核时已经结束：只报结束", async () => {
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
  await settle(fake, ctx);
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.deepEqual(wakes[0].message.details.tasks, [{ id: "t-b", name: "任务B", status: "completed" }]);
  assert.deepEqual(wakes[0].message.details.stalls, []);
  assert.equal((wakes[0].message.content as string).includes("stalled"), false);
});

test("报了疑似卡住，发之前又有了新输出：丢掉", async () => {
  let st: any = { size: 10, mtimeMs: 1 };
  const { clock, fake, ctx, idle, root } = setup({ env: { XH_BG_STALL_MINUTES: "1" }, statFile: () => st });
  await startSession(fake, ctx);
  idle.value = false;
  await emitRunningToolResult(fake, ctx, { taskId: "t-b", name: "任务B" });
  clock.advance(60_000);
  assert.equal(readState(root).queueLength, 1);
  st = { size: 20, mtimeMs: 2 };
  idle.value = true;
  await settle(fake, ctx);
  assert.equal(wakeMessages(fake).length, 0, "有新输出后不再报卡住");
  assert.equal(fake.messages.length, 0);
  assert.equal(readState(root).queueLength, 0);
});

test("模型本轮已经读过结束通知：不再唤醒", async () => {
  const { clock, branch, fake, ctx, idle, root } = setup();
  await startSession(fake, ctx);
  await startBgRun(fake, ctx, { callId: "c-a", taskId: "t-a", name: "任务A" });
  idle.value = false;
  fake.emitTerminal(terminalPayload("t-a", "failed", "任务A"));
  pushNotification(branch, { id: "t-a", name: "任务A", status: "failed" }, clock.nowMs - 10);
  pushAssistant(branch, { stopReason: "stop" }, clock.nowMs - 5);
  idle.value = true;
  await settle(fake, ctx);
  assert.equal(wakeMessages(fake).length, 0);
  assert.equal(readState(root).queueLength, 0);
  // A later duplicate terminal event is remembered as already woken.
  fake.emitTerminal(terminalPayload("t-a", "failed", "任务A"));
  await settle(fake, ctx);
  assert.equal(wakeMessages(fake).length, 0);
});

test("一轮进行中不打断；同一任务连着报两次终态，只留最新的", async () => {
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
  await settle(fake, ctx);
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.deepEqual(wakes[0].message.details.tasks, [{ id: "t-a", name: "任务A", status: "failed" }]);
  assert.deepEqual(wakes[0].message.details.stalls, []);
  assert.ok((wakes[0].message.content as string).includes("任务A (failed)"));
});

test("等用户回答时事件只攒着不开轮；回答后摘要随那一轮带上", async () => {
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
  await settle(fake, ctx);
  assert.equal(fake.messages.length, sentBefore);
  const again = await fake.emit("context", { type: "context", messages }, ctx);
  // 主控验收改：同一条用户消息每次都贴回同一段摘要（前缀一致、缓存不断），且不重复叠加。
  assert.ok(again && Array.isArray(again.messages));
  assert.equal(again.messages[1].content, injected, "后续请求贴回同一段摘要");
  assert.equal((again.messages[1].content as string).split("[XH_PENDING_EVENTS]").length, 2, "只贴一段");
});

test("队列里有东西时用户发消息：摘要只进上下文，不显示、不写会话记录", async () => {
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
  await settle(fake, ctx);
  assert.equal(wakeMessages(fake).length, 0, "队列已清空，不会再补一轮");
});

test("消息内容是数组时，摘要只追加一个文本块，原数组不变", async () => {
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

test("摘要跟着那条用户消息走：同一轮多次请求和下一轮都贴在同一条上", async () => {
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
  await settle(fake, ctx);
  // 下一轮：新用户消息（同样文字、不同时间戳）不应被贴摘要
  const nextTurn = [...base, { role: "assistant", content: "好" }, { role: "user", content: "先看别的", timestamp: tsUser + 5000 }];
  const third = await fake.emit("context", { type: "context", messages: nextTurn }, ctx);
  assert.equal(third.messages[0].content, injected, "旧消息仍带同一段摘要，前缀不变");
  assert.equal(third.messages[2].content, "先看别的", "新消息不带摘要");
  assert.equal(fake.entries.length, 0);
});

test("用户中止一轮后不自动发；队列留到下次用户发消息时带上", async () => {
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
  await settle(fake, ctx);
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

test("收尾检查进行中先等它走完，再恢复发送", async () => {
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
  await settle(fake, ctx);
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1, "门禁走完后同一个边界发出");
  assert.deepEqual(wakes[0].message.details.tasks, [{ id: "t-a", name: "任务A", status: "completed" }]);
  state = readState(root);
  assert.equal(state.paused, null);
  assert.equal(state.queueLength, 0);
});

test("断线续跑和唤醒同时到期：只发续跑，摘要并进去", async () => {
  const { clock, branch, fake, ctx, root } = setup();
  await startSession(fake, ctx);
  pushError(branch, "Connection reset by peer", START);
  await settle(fake, ctx);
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
    erroredAt: START,
    errorMessage: "Connection reset by peer",
  });
  assert.equal(resumes[0].options.triggerTurn, true);
  assert.equal(resumes[0].options.deliverAs, "followUp");
  state = readState(root);
  assert.equal(state.queueLength, 0);
  assert.equal(state.autoTurns, 1);
  assert.equal(state.paused, null);
});

test("连续 6 轮自动唤醒后暂停并告警；用户发消息就清零并解决，1 小时后清理", async () => {
  const { clock, fake, ctx, idle, root } = setup();
  await startSession(fake, ctx);
  for (let i = 1; i <= 6; i++) {
    await startBgRun(fake, ctx, { callId: "c" + i, taskId: "t" + i, name: "job" + i });
    idle.value = false;
    fake.emitTerminal(terminalPayload("t" + i, "completed", "job" + i));
    assert.equal(wakeMessages(fake).length, i - 1, "hold while running #" + i);
    idle.value = true;
    await settle(fake, ctx);
    assert.equal(wakeMessages(fake).length, i, "wake #" + i);
  }
  let state = readState(root);
  assert.equal(state.autoTurns, 6);
  assert.equal(state.paused, null, "没有更多事件要发，不算暂停");
  assert.deepEqual(state.alerts, []);

  // 7th event: no more automatic turns, one alert, queue kept.
  await startBgRun(fake, ctx, { callId: "c7", taskId: "t7", name: "job7" });
  idle.value = false;
  fake.emitTerminal(terminalPayload("t7", "completed", "job7"));
  idle.value = true;
  await settle(fake, ctx);
  assert.equal(wakeMessages(fake).length, 6, "到上限后停发");
  state = readState(root);
  assert.equal(state.queueLength, 1);
  assert.equal(state.paused, "budget");
  assert.equal(state.finalSettled, false);
  assert.equal(state.alerts.length, 1);
  assert.equal(state.alerts[0].kind, "budget_paused");
  assert.equal(state.alerts[0].taskId, null);
  assert.equal(state.alerts[0].taskName, null);
  assert.equal(state.alerts[0].text, "自动唤醒连续 6 轮没有进展，已暂停，等你处理");
  assert.equal(state.alerts[0].resolved, false);
  await settle(fake, ctx);
  state = readState(root);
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

test("连续自动唤醒的上限按用户设的算", async () => {
  const { fake, ctx, idle, root } = setup({ userValues: { maxAutoTurns: 2 } });
  await startSession(fake, ctx);
  for (let i = 1; i <= 3; i++) {
    await startBgRun(fake, ctx, { callId: "c" + i, taskId: "t" + i, name: "job" + i });
    idle.value = false;
    fake.emitTerminal(terminalPayload("t" + i, "completed", "job" + i));
    idle.value = true;
    await settle(fake, ctx);
  }
  assert.equal(wakeMessages(fake).length, 2);
  const state = readState(root);
  assert.equal(state.maxAutoTurns, 2);
  assert.equal(state.paused, "budget");
  assert.ok(state.alerts[0].text.includes("2"), "告警文字写实际上限");
});

test("同一任务第二次沉默：不唤醒模型，改发卡住告警；任务结束就解决，1 小时后清理", async () => {
  let st: any = { size: 10, mtimeMs: 1 };
  const { clock, fake, ctx, idle, root } = setup({ env: { XH_BG_STALL_MINUTES: "1" }, statFile: () => st });
  await startSession(fake, ctx);
  await emitRunningToolResult(fake, ctx, { taskId: "t-b", name: "卡住的 B" });
  clock.advance(60_000);
  assert.equal(wakeMessages(fake).length, 1, "第一段静默照常唤醒");
  await settle(fake, ctx);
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

test("发了消息却没有跑起来：之后的自动唤醒不会一直被挡住", async () => {
  const s = setup();
  await startSession(s.fake, s.ctx);
  await startBgRun(s.fake, s.ctx, { callId: "c-a", taskId: "t-a", name: "任务A" });
  await s.fake.emit("input", { type: "input", text: "没有密钥", source: "rpc" }, s.ctx);
  s.fake.emitTerminal(terminalPayload("t-a", "completed", "任务A"));
  assert.equal(wakeMessages(s.fake).length, 0, "刚发消息时先让用户那一轮开始");
  s.clock.advance(60_000);
  assert.equal(wakeMessages(s.fake).length, 1);
});

test("那一轮正在启动或已经在跑：自动唤醒仍然等着", async () => {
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
