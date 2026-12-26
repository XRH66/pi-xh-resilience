// 后台任务多久没输出算卡住。运行：node --test watchdog.test.ts
import test from "node:test";
import assert from "node:assert/strict";
import * as path from "node:path";
import { summarizeProcessTree } from "./processTree.ts";
import { START, setup, flushAsync, readSchema, readState, pushAssistant, pushError, pushCustomMessage, pushBgRun, pushNotification, startSession, settle, terminalPayload, emitRunningToolResult, wakeMessages } from "./testKit.ts";

test("静默超过阈值只报一次，输出增长后重新计时", async () => {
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
  await startSession(fake, ctx);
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
    "[XH_BG_WAKE] 1 background task may be stalled: 重建销售索引 (no output for 1m, may be stuck). Check its output with bg_logs; stop it with bg_kill if it is stuck.",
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

test("输出在阈值前增长就重新计时，不误报", async () => {
  let currentStat = { size: 10, mtimeMs: 100 };
  const { clock, fake, ctx } = setup({ env: { XH_BG_STALL_MINUTES: "1" }, statFile: () => currentStat });
  await startSession(fake, ctx);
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

test("任务结束通知后停止监视，不再报警", async () => {
  const { clock, branch, fake, ctx } = setup({ env: { XH_BG_STALL_MINUTES: "1" } });
  await startSession(fake, ctx);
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

test("只盯普通运行中的 bg_run 任务", async () => {
  const { clock, fake, ctx } = setup({ env: { XH_BG_STALL_MINUTES: "1" } });
  await startSession(fake, ctx);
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

test("输出文件不存在也按静默计时，文件出现后重新计时", async () => {
  let currentStat: any = null;
  const { clock, fake, ctx } = setup({ env: { XH_BG_STALL_MINUTES: "1" }, statFile: () => currentStat });
  await startSession(fake, ctx);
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

test("会话关闭时清掉计时器，包括等着续跑的", async () => {
  const { clock, branch, fake, ctx } = setup({ env: { XH_BG_STALL_MINUTES: "1" } });
  await startSession(fake, ctx);
  await fake.emit(
    "tool_result",
    { toolName: "bg_run", isError: false, details: { task: { id: "s1", name: "后台", outputPath: "s.log", status: "running", isAgent: false } } },
    ctx,
  );
  pushError(branch, "Connection error.", clock.nowMs);
  await settle(fake, ctx);
  assert.equal(clock.intervalCount, 1);
  assert.equal(clock.timeoutCount, 1);
  assert.ok(clock.unrefCount >= 2);

  await fake.emit("session_shutdown", { type: "session_shutdown", reason: "quit" }, ctx);
  assert.equal(clock.intervalCount, 0);
  assert.equal(clock.timeoutCount, 0);
  clock.advance(1_000_000);
  assert.equal(fake.messages.length, 0);
});

test("会话恢复后已报过的任务不重复报，已结束任务不监视，输出增长后重新计时", async () => {
  let currentStat = { size: 50, mtimeMs: 500 };
  const { clock, branch, fake, ctx } = setup({
    env: { XH_BG_STALL_MINUTES: "1", XH_BG_STALL_ESCALATE: "off" },
    statFile: () => currentStat,
  });
  pushBgRun(branch, { id: "r1", name: "已报任务", outputPath: ".pi\\tasks\\r1.output", status: "running", isAgent: false }, START - 120_000);
  pushCustomMessage(
    branch,
    "xh_bg_stall",
    "后台任务 已报任务（r1）已 1 分钟没有新输出，可能卡住了。请用 bg_logs 查看，必要时终止并重跑。",
    { taskId: "r1", name: "已报任务", silentMs: 60_000, thresholdMs: 60_000, outputPath: path.resolve("X:\\proj", ".pi\\tasks\\r1.output") },
    START - 60_000,
  );
  pushBgRun(branch, { id: "r2", name: "已结束任务", outputPath: ".pi\\tasks\\r2.output", status: "running", isAgent: false }, START - 120_000);
  pushNotification(branch, { id: "r2", name: "已结束任务", status: "completed" }, START - 10_000);
  // 最后一条助手消息之后的结束通知才算未读；补一条助手消息表示 r2 已被读过。
  pushAssistant(branch, { stopReason: "stop" }, START - 5_000);
  await startSession(fake, ctx);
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

test("恢复未报过的运行中任务会继续盯并按阈值报告", async () => {
  const { clock, branch, fake, ctx } = setup({ env: { XH_BG_STALL_MINUTES: "1" } });
  pushBgRun(branch, { id: "w1", name: "恢复任务", outputPath: "w.log", status: "running", isAgent: false }, START - 30_000);
  await startSession(fake, ctx);
  assert.equal(clock.intervalCount, 1);
  clock.advance(30_000);
  assert.equal(fake.messages.length, 0);
  clock.advance(30_000);
  assert.equal(fake.messages.length, 1);
  assert.equal(fake.messages[0].message.details.stalls[0].taskId, "w1");
});

test("模型输出时到了阈值先存着，一轮结束时仍卡着才发", async () => {
  const { clock, fake, ctx } = setup({ env: { XH_BG_STALL_MINUTES: "1" } });
  await startSession(fake, ctx);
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
  await settle(fake, ctx);
  const stalls = fake.messages.filter(
    (entry: any) =>
      entry.message.customType === "xh_bg_wake" &&
      Array.isArray(entry.message.details?.stalls) &&
      entry.message.details.stalls.length > 0,
  );
  assert.equal(stalls.length, 1);
  assert.equal(
    stalls[0].message.content,
    "[XH_BG_WAKE] 1 background task may be stalled: 长任务 (no output for 1m, may be stuck). Check its output with bg_logs; stop it with bg_kill if it is stuck.",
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

test("先存着的，任务在一轮结束前已结束就丢掉", async () => {
  const { clock, fake, ctx } = setup({ env: { XH_BG_STALL_MINUTES: "1" } });
  await startSession(fake, ctx);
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
  await settle(fake, ctx);
  assert.equal(fake.messages.length, 0, "stale report discarded");
  clock.advance(600_000);
  assert.equal(fake.messages.length, 0);
});

test("声明安静时长的工具：参数越界、任务不存在、任务已结束都返回错误文字，不抛异常", async () => {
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

test("声明了 3 分钟就按 3 分钟，不看默认阈值", async () => {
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

test("没声明时按任务自己的节奏放宽：默认值和最长输出间隔的若干倍取大的", async () => {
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

test("有声明时盖过按节奏学到的阈值", async () => {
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

test("进程还在用 CPU（增长超过 0.5 秒）就不报，重新计时", async () => {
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

test("读写字节有增加也算还在干活", async () => {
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

test("没有进程号、查询失败或超过 5 秒：跳过这一步，照常报", async () => {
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

test("阈值设成 0 就关掉看门狗；统计进程树时只算根进程和它的子进程", async () => {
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

test("关了“第二次改成告警”时，第二次沉默照旧唤醒模型", async () => {
  let st: any = { size: 10, mtimeMs: 1 };
  const { fake, ctx, clock, root } = setup({
    env: { XH_BG_STALL_MINUTES: "1", XH_BG_STALL_ESCALATE: "off" },
    statFile: () => st,
  });
  await startSession(fake, ctx);
  await emitRunningToolResult(fake, ctx, { taskId: "t-e", name: "第二段照旧" });
  clock.advance(60_000);
  assert.equal(wakeMessages(fake).length, 1);
  await settle(fake, ctx);
  st = { size: 20, mtimeMs: 2 };
  clock.advance(30_000); // observe first output baseline
  clock.advance(30_000); // silent 30 s
  clock.advance(30_000); // silent 60 s -> second segment
  const wakes = wakeMessages(fake);
  assert.equal(wakes.length, 2, "第二段静默仍唤醒模型");
  assert.equal(wakes[1].message.details.stalls[0].taskId, "t-e");
  assert.equal(readState(root).alerts.length, 0);
});
