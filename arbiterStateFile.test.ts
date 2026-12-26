// 状态写进文件、重启后怎么接上。运行：node --test arbiterStateFile.test.ts
import test from "node:test";
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as path from "node:path";
import { isValidSessionId } from "./arbiterStateFile.ts";
import { START, newRoot, setup, flushAsync, stateDir, writeStateFile, readState, stateOrNull, pushAssistant, pushCustomMessage, pushCustomEntry, pushBgRun, pushNotification, pushAsk, startSession, settle, terminalPayload, startBgRun, emitRunningToolResult, wakeMessages } from "./testKit.ts";

const writePendingState = (root: string, pending: any[]) => writeStateFile(root, {
  sessionId: "sess-1", queueLength: pending.length, paused: null, autoTurns: 0, maxAutoTurns: 6, runningBgTasks: 1, finalSettled: false, lastSettledAt: 0, alerts: [], pending, updatedAt: START - 20_000,
});

function deadOrAlive(alivePids: number[], calls: number[] = []) {
  return (pid: number) => { calls.push(pid); return alivePids.includes(pid); };
}

test("字段齐全；是否落定随运行中的任务、队列和自动唤醒变化；写完不留临时文件", async () => {
  const { clock, fake, ctx, idle, root } = setup();
  await startSession(fake, ctx);
  let state = readState(root);
  assert.deepEqual(Object.keys(state), [
    "sessionId",
    "queueLength",
    "paused",
    "autoTurns",
    "autoTurnsTotal",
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
  await settle(fake, ctx);
  state = readState(root);
  assert.equal(state.queueLength, 0);
  assert.equal(state.autoTurns, 1);
  assert.equal(state.paused, null);
  assert.equal(state.finalSettled, false, "刚发出的自动轮还没落定");
  assert.equal(state.lastSettledAt, clock.nowMs);
  await fake.emit("agent_start", { type: "agent_start" }, ctx);
  await settle(fake, ctx);
  state = readState(root);
  assert.equal(state.finalSettled, true, "停下、无后台任务、队列空、无暂停原因");
  assert.equal(state.autoTurns, 1);
  assert.deepEqual(fs.readdirSync(stateDir(root)), ["sess-1.json"]);
});

test("会话编号不合法就不写文件；启动时清掉 30 天没更新的旧文件", async () => {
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
  const dir = stateDir(root);
  fs.mkdirSync(dir, { recursive: true });
  const oldFile = path.join(dir, "old-session.json");
  const freshFile = path.join(dir, "fresh-session.json");
  fs.writeFileSync(oldFile, "{}", "utf8");
  fs.writeFileSync(freshFile, "{}", "utf8");
  fs.utimesSync(oldFile, new Date(START - 31 * 24 * 3_600_000), new Date(START - 31 * 24 * 3_600_000));
  fs.utimesSync(freshFile, new Date(START - 60 * 3_600_000), new Date(START - 60 * 3_600_000));
  const { fake, ctx } = setup({ piAgentRoot: root });
  await startSession(fake, ctx);
  assert.equal(fs.existsSync(oldFile), false, "超过 30 天未更新的删除");
  assert.equal(fs.existsSync(freshFile), true, "停了一个周末的保留");
  assert.equal(fs.existsSync(path.join(dir, "sess-1.json")), true, "当前会话状态写入");
});

test("清理时留着仍在运行的进程写的，删掉已退出进程的", async () => {
  const root = newRoot();
  const old = START - 31 * 24 * 3_600_000;
  writeStateFile(root, { sessionId: "live", ownerPid: process.pid, updatedAt: old }, "live");
  writeStateFile(root, { sessionId: "gone", ownerPid: 2_147_000_001, updatedAt: old }, "gone");
  const s = setup({ piAgentRoot: root });
  await startSession(s.fake, s.ctx);
  assert.equal(stateOrNull(root, "live") !== null, true);
  assert.equal(stateOrNull(root, "gone"), null);
});

test("自己的状态文件停了超过 30 天，也先读回再清理", async () => {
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
      lastSettledAt: START - age,
      alerts: [
        { id: "budget-old", kind: "budget_paused", taskId: null, taskName: null, text: "自动唤醒已暂停", createdAt: START - age, resolved: false },
      ],
      pending: [{ kind: "terminal", taskId: "t-old", taskName: "旧任务", status: "failed", at: START - age }],
      updatedAt: START - age,
    });
    const { fake, ctx } = setup({ piAgentRoot: root });
    await startSession(fake, ctx, "resume");
    const state = readState(root);
    assert.equal(state.autoTurns, 6);
    assert.equal(state.alerts.length, 1);
    assert.equal(state.pending.length, 1);
  }
});

test("重启时有没读过的结束通知：空闲后一个检查周期内补发一次，并算进自动唤醒次数", async () => {
  const root = newRoot();
  const branch: any[] = [];
  pushBgRun(
    branch,
    { id: "t-done", name: "已完成任务", outputPath: ".pi\\tasks\\t-done.output", status: "running", isAgent: false, triggerOnCompletion: false },
    START - 50_000,
  );
  pushNotification(branch, { id: "t-done", name: "已完成任务", status: "completed" }, START - 40_000);
  const { clock, fake, ctx } = setup({ piAgentRoot: root, branch });
  await startSession(fake, ctx, "resume");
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
    at: START - 40_000,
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
  await settle(fake, ctx);
  assert.equal(readState(root).finalSettled, true);
  clock.advance(600_000);
  await flushAsync();
  assert.equal(wakeMessages(fake).length, 1, "只补发一次");
});

test("读过的通知、唤醒过的任务不补发；没有待处理的就不安排检查", async () => {
  const root = newRoot();
  const branch: any[] = [];
  pushBgRun(branch, { id: "t-read", name: "已读任务", outputPath: ".pi\\tasks\\t-read.output", status: "running", isAgent: false, triggerOnCompletion: false }, START - 50_000);
  pushNotification(branch, { id: "t-read", name: "已读任务", status: "completed" }, START - 40_000);
  pushAssistant(branch, { stopReason: "stop" }, START - 39_000);
  pushBgRun(branch, { id: "t-woken", name: "已唤醒任务", outputPath: ".pi\\tasks\\t-woken.output", status: "running", isAgent: false, triggerOnCompletion: false }, START - 38_000);
  pushNotification(branch, { id: "t-woken", name: "已唤醒任务", status: "completed" }, START - 37_000);
  pushCustomMessage(
    branch,
    "xh_bg_wake",
    "[XH_BG_WAKE] 1 background task finished: 已唤醒任务 (completed). See the notifications above.",
    { tasks: [{ id: "t-woken", name: "已唤醒任务", status: "completed" }], coalescedMs: 0 },
    START - 36_000,
  );
  const { clock, fake, ctx } = setup({ piAgentRoot: root, branch });
  await startSession(fake, ctx, "resume");
  const state = readState(root);
  assert.equal(state.queueLength, 0, "已读过与已唤醒的都不进队列");
  assert.deepEqual(state.pending, []);
  assert.equal(clock.timeoutCount, 0, "队列为空不安排补发检查");
  clock.advance(120_000);
  await flushAsync();
  assert.equal(fake.messages.length, 0, "已读过的不补发");
  assert.equal(wakeMessages(fake).length, 0);
});

test("在等用户回答时不补发，队列留着", async () => {
  const root = newRoot();
  const branch: any[] = [];
  pushBgRun(branch, { id: "t-ask", name: "等回答任务", outputPath: ".pi\\tasks\\t-ask.output", status: "running", isAgent: false, triggerOnCompletion: false }, START - 50_000);
  pushNotification(branch, { id: "t-ask", name: "等回答任务", status: "completed" }, START - 40_000);
  pushAsk(branch, START - 30_000);
  const { clock, fake, ctx } = setup({ piAgentRoot: root, branch });
  await startSession(fake, ctx, "resume");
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

test("没有待发队列的旧状态文件也能读：次数、落定时间和没解决的告警恢复，已解决的不恢复", async () => {
  const root = newRoot();
  writeStateFile(root, {
    sessionId: "sess-1",
    queueLength: 0,
    paused: null,
    autoTurns: 2,
    maxAutoTurns: 6,
    runningBgTasks: 0,
    finalSettled: true,
    lastSettledAt: START - 1234,
    alerts: [
      {
        id: "stuck-old",
        kind: "task_stuck",
        taskId: "t-stuck",
        taskName: "老任务",
        text: "任务 老任务（t-stuck）可能卡死，要不要停掉",
        createdAt: START - 5000,
        resolved: false,
      },
      {
        id: "resolved-old",
        kind: "budget_paused",
        taskId: null,
        taskName: null,
        text: "自动唤醒已连续 6 轮，已暂停，等你看一下",
        createdAt: START - 9000,
        resolved: true,
      },
    ],
    updatedAt: START - 1000,
  });
  const { clock, fake, ctx } = setup({ piAgentRoot: root });
  await startSession(fake, ctx, "resume");
  const state = readState(root);
  assert.equal(state.autoTurns, 2, "旧格式也能读 autoTurns");
  assert.equal(state.lastSettledAt, START - 1234);
  assert.equal(state.alerts.length, 1, "只恢复未解决告警");
  assert.deepEqual(state.alerts[0], {
    id: "stuck-old",
    kind: "task_stuck",
    taskId: "t-stuck",
    taskName: "老任务",
    text: "任务 老任务（t-stuck）可能卡死，要不要停掉",
    createdAt: START - 5000,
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

test("恢复时已到上限且告警没解决：不补发", async () => {
  const root = newRoot();
  writeStateFile(root, {
    sessionId: "sess-1",
    queueLength: 1,
    paused: "budget",
    autoTurns: 6,
    maxAutoTurns: 6,
    runningBgTasks: 0,
    finalSettled: false,
    lastSettledAt: START - 7000,
    alerts: [
      {
        id: "budget-old",
        kind: "budget_paused",
        taskId: null,
        taskName: null,
        text: "自动唤醒已连续 6 轮，已暂停，等你看一下",
        createdAt: START - 6000,
        resolved: false,
      },
    ],
    pending: [{ kind: "terminal", taskId: "t-old", taskName: "旧任务", status: "failed", at: START - 2000 }],
    updatedAt: START - 500,
  });
  const { clock, fake, ctx } = setup({ piAgentRoot: root });
  await startSession(fake, ctx, "resume");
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

test("恢复的次数接着数：补发后到上限就暂停，没解决的告警留到解决", async () => {
  const root = newRoot();
  writeStateFile(root, {
    sessionId: "sess-1",
    queueLength: 1,
    paused: null,
    autoTurns: 2,
    maxAutoTurns: 6,
    runningBgTasks: 0,
    finalSettled: false,
    lastSettledAt: START - 7000,
    alerts: [
      {
        id: "stuck-old",
        kind: "task_stuck",
        taskId: "t-stuck",
        taskName: "老任务",
        text: "任务 老任务（t-stuck）可能卡死，要不要停掉",
        createdAt: START - 6000,
        resolved: false,
      },
    ],
    pending: [{ kind: "terminal", taskId: "t-next", taskName: "下一任务", status: "completed", at: START - 2000 }],
    updatedAt: START - 500,
  });
  const { clock, fake, ctx } = setup({ piAgentRoot: root, userValues: { maxAutoTurns: 3 } });
  await startSession(fake, ctx, "resume");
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
  assert.equal(state.paused, null);
  await startBgRun(fake, ctx, { callId: "c-more", taskId: "t-more", name: "再来一个" });
  await settle(fake, ctx);
  fake.emitTerminal(terminalPayload("t-more", "failed", "再来一个"));
  clock.advance(30_000);
  await flushAsync();
  assert.equal(wakeMessages(fake).length, 1, "到上限后不再发");
  state = readState(root);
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

test("待发队列写进状态文件，重启后读回、合并、排好序再发", async () => {
  const root = newRoot();
  const first = setup({ piAgentRoot: root, env: { XH_BG_STALL_MINUTES: "1" } });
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
  assert.deepEqual(state.pending[0], { kind: "terminal", taskId: "t-a", taskName: "任务A", status: "completed", at: START });
  assert.deepEqual(state.pending[1], { kind: "terminal", taskId: "t-b", taskName: "任务B", status: "failed", at: START });
  assert.deepEqual(state.pending[2], { kind: "stall", taskId: "t-s", taskName: "疑似卡住任务", status: "stalled:1", at: START + 60_000 });
  for (const item of state.pending) {
    assert.deepEqual(Object.keys(item), ["kind", "taskId", "taskName", "status", "at"]);
  }
  assert.equal(first.fake.messages.length, 0, "第一个进程里模型忙，队列未发");

  // "Restart": a fresh extension instance over the same piAgentRoot and session id, empty branch.
  const second = setup({ piAgentRoot: root, start: START + 60_000 });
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

test("重启后发之前再复核：以会话里的最新状态为准，已经读过的丢掉", async () => {
  const root = newRoot();
  const branch: any[] = [];
  pushNotification(branch, { id: "t2", name: "任务2", status: "completed" }, START - 5000);
  pushAssistant(branch, { stopReason: "stop" }, START - 4000); // t2 already read by the model
  pushBgRun(branch, { id: "t1", name: "任务1", outputPath: ".pi\\tasks\\t1.output", status: "running", isAgent: false, triggerOnCompletion: false }, START - 3000);
  pushNotification(branch, { id: "t1", name: "任务1", status: "failed" }, START - 1000); // unread latest for t1
  writeStateFile(root, {
    sessionId: "sess-1",
    queueLength: 2,
    paused: null,
    autoTurns: 0,
    maxAutoTurns: 6,
    runningBgTasks: 0,
    finalSettled: false,
    lastSettledAt: START - 6000,
    alerts: [],
    pending: [
      { kind: "terminal", taskId: "t1", taskName: "任务1", status: "completed", at: START - 2000 },
      { kind: "terminal", taskId: "t2", taskName: "任务2", status: "failed", at: START - 2500 },
    ],
    updatedAt: START - 500,
  });
  const { clock, fake, ctx } = setup({ piAgentRoot: root, branch });
  await startSession(fake, ctx, "resume");
  let state = readState(root);
  assert.equal(state.queueLength, 1, "t2 已读过被丢弃；t1 同任务只留最新");
  assert.deepEqual(state.pending, [
    { kind: "terminal", taskId: "t1", taskName: "任务1", status: "failed", at: START - 1000 },
  ]);
  clock.advance(30_000);
  await flushAsync();
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1);
  assert.equal(JSON.stringify(wakes[0].message.details.tasks), JSON.stringify([{ id: "t1", name: "任务1", status: "failed" }]));
  assert.equal((wakes[0].message.content as string).includes("任务2"), false);
});

test("重启时收尾检查还在进行：先不补发，走完后正常发一次", async () => {
  const root = newRoot();
  const branch: any[] = [];
  pushBgRun(branch, { id: "t-g", name: "门禁任务", outputPath: ".pi\\tasks\\t-g.output", status: "running", isAgent: false, triggerOnCompletion: false }, START - 3000);
  pushNotification(branch, { id: "t-g", name: "门禁任务", status: "completed" }, START - 1000);
  pushCustomMessage(branch, "orch_settle_gate", "[SETTLE_GATE 1/6] open tasks remain", undefined, START - 500);
  const { clock, fake, ctx } = setup({ piAgentRoot: root, branch });
  await startSession(fake, ctx, "resume");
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
  await settle(fake, ctx);
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 1, "门禁走完后发出一次");
  assert.deepEqual(wakes[0].message.details.tasks, [{ id: "t-g", name: "门禁任务", status: "completed" }]);
  state = readState(root);
  assert.equal(state.autoTurns, 1);
  assert.equal(state.paused, null);
  assert.equal(state.queueLength, 0);
  assert.deepEqual(state.pending, []);
});

test("补发前用户先发了消息：不另开一轮，摘要随用户这一轮带上", async () => {
  const root = newRoot();
  const branch: any[] = [];
  pushBgRun(branch, { id: "t-x", name: "任务X", outputPath: ".pi\\tasks\\t-x.output", status: "running", isAgent: false, triggerOnCompletion: false }, START - 50_000);
  pushNotification(branch, { id: "t-x", name: "任务X", status: "failed" }, START - 40_000);
  const { clock, fake, ctx } = setup({ piAgentRoot: root, branch });
  await startSession(fake, ctx, "resume");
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

test("已排队但会话里没有通知：不算运行中，补发的唤醒指向输出文件", async () => {
  const root = newRoot();
  const branch: any[] = [];
  pushBgRun(branch, { id: "t-r", name: "rs-a", outputPath: ".pi\\tasks\\t-r.output", status: "running", isAgent: false }, START - 60_000);
  writePendingState(root, [{ kind: "terminal", taskId: "t-r", taskName: "rs-a", status: "completed", at: START - 30_000 }]);
  const { clock, fake, ctx } = setup({ piAgentRoot: root, branch });
  await startSession(fake, ctx, "resume");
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

test("同时恢复一个还在跑的任务：它仍算运行中，补发只指向结束的那个", async () => {
  const root = newRoot();
  const branch: any[] = [];
  pushBgRun(branch, { id: "t-done", name: "已完", outputPath: "done.output", status: "running", isAgent: false }, START - 60_000);
  pushBgRun(branch, { id: "t-live", name: "还在跑", outputPath: "live.output", status: "running", isAgent: false }, START - 59_000);
  writePendingState(root, [{ kind: "terminal", taskId: "t-done", taskName: "已完", status: "failed", at: START - 30_000 }]);
  const { clock, fake, ctx } = setup({ piAgentRoot: root, branch });
  await startSession(fake, ctx, "resume");
  assert.equal(readState(root).runningBgTasks, 1, "只剩还在跑的那个");
  clock.advance(31_000);
  await flushAsync();
  const text = String(wakeMessages(fake)[0]?.message.content ?? "");
  assert.ok(text.includes("已完: done.output"), text);
  assert.ok(!text.includes("live.output"), "还在跑的任务不出现在唤醒里");
});

test("会话里有没读过的通知：唤醒写“见上面的通知”，不附输出文件", async () => {
  const root = newRoot();
  const branch: any[] = [];
  pushBgRun(branch, { id: "t-n", name: "有通知", outputPath: "n.output", status: "running", isAgent: false }, START - 60_000);
  pushNotification(branch, { id: "t-n", name: "有通知", status: "completed" }, START - 40_000);
  const { clock, fake, ctx } = setup({ piAgentRoot: root, branch });
  await startSession(fake, ctx, "resume");
  assert.equal(readState(root).runningBgTasks, 0);
  clock.advance(31_000);
  await flushAsync();
  const text = String(wakeMessages(fake)[0]?.message.content ?? "");
  assert.ok(text.includes("See the notifications above"), text);
  assert.ok(!text.includes("n.output"));
});

test("任务进程已经不在：不算运行中，补发一次唤醒，按已停止处理并指向输出文件", async () => {
  const root = newRoot();
  const branch: any[] = [];
  pushBgRun(branch, { id: "t-dead", name: "quiet-y", outputPath: ".pi\\tasks\\t-dead.output", status: "running", isAgent: false, pid: 4321 }, START - 600_000);
  const calls: number[] = [];
  const { clock, fake, ctx } = setup({ piAgentRoot: root, branch, isProcessAlive: deadOrAlive([], calls) });
  await startSession(fake, ctx, "resume");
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

test("任务进程还在：照旧算运行中，不补发", async () => {
  const root = newRoot();
  const branch: any[] = [];
  pushBgRun(branch, { id: "t-live", name: "还在跑", outputPath: "live.output", status: "running", isAgent: false, pid: 777 }, START - 60_000);
  const { clock, fake, ctx } = setup({ piAgentRoot: root, branch, isProcessAlive: deadOrAlive([777]) });
  await startSession(fake, ctx, "resume");
  assert.equal(readState(root).runningBgTasks, 1);
  clock.advance(31_000);
  await flushAsync();
  assert.equal(wakeMessages(fake).length, 0);
});

test("没有进程号或核对出错：仍算运行中", async () => {
  const root = newRoot();
  const branch: any[] = [];
  pushBgRun(branch, { id: "t-nopid", name: "无进程号", outputPath: "a.output", status: "running", isAgent: false }, START - 60_000);
  pushBgRun(branch, { id: "t-err", name: "核对出错", outputPath: "b.output", status: "running", isAgent: false, pid: 55 }, START - 59_000);
  const calls: number[] = [];
  const { clock, fake, ctx } = setup({ piAgentRoot: root, branch, isProcessAlive: (pid: number) => { calls.push(pid); throw new Error("boom"); } });
  await startSession(fake, ctx, "resume");
  assert.deepEqual(calls, [55], "没有进程号的不核对");
  assert.equal(readState(root).runningBgTasks, 2);
  clock.advance(31_000);
  await flushAsync();
  assert.equal(wakeMessages(fake).length, 0);
});

test("一个还在、一个不在：只补发不在的那个", async () => {
  const root = newRoot();
  const branch: any[] = [];
  pushBgRun(branch, { id: "t-a", name: "已死", outputPath: "dead.output", status: "running", isAgent: false, pid: 1 }, START - 60_000);
  pushBgRun(branch, { id: "t-b", name: "活着", outputPath: "alive.output", status: "running", isAgent: false, pid: 2 }, START - 59_000);
  const { clock, fake, ctx } = setup({ piAgentRoot: root, branch, isProcessAlive: deadOrAlive([2]) });
  await startSession(fake, ctx, "resume");
  assert.equal(readState(root).runningBgTasks, 1);
  clock.advance(31_000);
  await flushAsync();
  const text = String(wakeMessages(fake)[0]?.message.content ?? "");
  assert.ok(text.includes("已死: dead.output"), text);
  assert.ok(!text.includes("alive.output"));
});

test("结束通知模型已经读过：不核对进程，不重复补发", async () => {
  const root = newRoot();
  const branch: any[] = [];
  pushBgRun(branch, { id: "t-n", name: "有通知", outputPath: "n.output", status: "running", isAgent: false, pid: 9 }, START - 60_000);
  pushNotification(branch, { id: "t-n", name: "有通知", status: "completed" }, START - 40_000);
  pushAssistant(branch, { role: "assistant", content: [{ type: "text", text: "看过了" }] }, START - 30_000);
  const calls: number[] = [];
  const { clock, fake, ctx } = setup({ piAgentRoot: root, branch, isProcessAlive: deadOrAlive([], calls) });
  await startSession(fake, ctx, "resume");
  assert.deepEqual(calls, []);
  clock.advance(31_000);
  await flushAsync();
  assert.equal(wakeMessages(fake).length, 0);
});

test("任务进程已经不在：恢复的卡住告警标为已处理", async () => {
  const root = newRoot();
  const branch: any[] = [];
  pushBgRun(branch, { id: "t-s", name: "卡住的", outputPath: "s.output", status: "running", isAgent: false, pid: 31 }, START - 600_000);
  fs.mkdirSync(stateDir(root), { recursive: true });
  fs.writeFileSync(path.join(stateDir(root), "sess-1.json"), JSON.stringify({ sessionId: "sess-1", queueLength: 0, paused: null, autoTurns: 1, maxAutoTurns: 6, runningBgTasks: 1, finalSettled: false, lastSettledAt: 0,
    alerts: [{ id: "task_stuck-1-1", kind: "task_stuck", taskId: "t-s", taskName: "卡住的", text: "任务 卡住的 可能卡死", createdAt: START - 100_000, resolved: false }], pending: [], updatedAt: START - 90_000 }), "utf8");
  const { fake, ctx } = setup({ piAgentRoot: root, branch, isProcessAlive: deadOrAlive([]) });
  await startSession(fake, ctx, "resume");
  const state = readState(root);
  assert.equal(state.runningBgTasks, 0);
  assert.ok(state.alerts.every((alert: any) => alert.resolved === true), JSON.stringify(state.alerts));
});

test("默认的核对办法：本进程算在，不存在的进程号算不在", async () => {
  const root = newRoot();
  const branch: any[] = [];
  pushBgRun(branch, { id: "t-self", name: "本进程", outputPath: "self.output", status: "running", isAgent: false, pid: process.pid }, START - 60_000);
  pushBgRun(branch, { id: "t-gone", name: "不存在", outputPath: "gone.output", status: "running", isAgent: false, pid: 2_147_000_001 }, START - 59_000);
  const { fake, ctx } = setup({ piAgentRoot: root, branch });
  await startSession(fake, ctx, "resume");
  assert.equal(readState(root).runningBgTasks, 1);
});

test("卡住了多少分钟，重启后仍是真实的数", async () => {
  const first = setup({ env: { XH_BG_STALL_MINUTES: "7" } });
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
