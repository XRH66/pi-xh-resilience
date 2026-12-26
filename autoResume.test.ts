// 断线后自动续跑。运行：node --test autoResume.test.ts
import test from "node:test";
import assert from "node:assert/strict";
import { modelErrorHttpStatus, isTransientModelError } from "./modelErrors.ts";
import { countResumeAttempts } from "./resumeRules.ts";
import xhResilience from "./index.ts";
import { START, createFakePi, setup, readState, pushAssistant, pushSuccess, pushError, pushUser, pushCustomMessage, pushCustomEntry, startSession, settle, terminalPayload, startBgRun, wakeMessages, resumeMessages } from "./testKit.ts";

/** 断一次、等续跑发出、把续跑消息记进会话。 */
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

test("默认导出注册扩展与 /xh-resume 命令", () => {
  const fake = createFakePi();
  xhResilience(fake.pi);
  assert.equal(fake.commands.has("xh-resume"), true);
  assert.match(fake.commands.get("xh-resume").description, /xh-resume/);
});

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
    assert.equal(isTransientModelError(text), true, text);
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
    assert.equal(isTransientModelError(text), false, text);
  }
});

test("网络错误后按 30/60/120 秒续跑，最多 3 次", async () => {
  const { clock, branch, fake, ctx } = setup();
  await startSession(fake, ctx);
  const delays = [30_000, 60_000, 120_000];

  for (let i = 0; i < 3; i++) {
    const erroredAt = clock.nowMs;
    pushError(branch, "Connection error.", erroredAt);
    await settle(fake, ctx);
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
  await settle(fake, ctx);
  clock.advance(1_000_000);
  assert.equal(fake.messages.length, 3);
  assert.ok(clock.unrefCount >= 3, "resume timers are unref()ed");
});

test("模型成功回复后，次数清零", async () => {
  const { clock, branch, fake, ctx } = setup();
  await startSession(fake, ctx);

  pushError(branch, "ECONNRESET", clock.nowMs);
  await settle(fake, ctx);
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
  await settle(fake, ctx);
  clock.advance(29_999);
  assert.equal(fake.messages.length, 1);
  clock.advance(1);
  assert.equal(fake.messages.length, 2);
  assert.equal(fake.messages[1].message.details.attempt, 1);
  assert.equal(fake.messages[1].message.details.delayMs, 30_000);
  assert.equal(fake.messages[1].message.details.errorMessage, "Connection error.");
});

test("用户发新消息后续跑次数重新算；扩展代发的消息和续跑本身不清零", async () => {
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

test("续跑次数用完记告警，会话不算完成；用户发消息或回复成功后解除", async () => {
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
    await startSession(fake, ctx);
    pushAssistant(branch, item.message, clock.nowMs);
    await fake.emit("agent_settled", { type: "agent_settled", aborted: item.aborted === true }, ctx);
    clock.advance(500_000);
    assert.equal(fake.messages.length, 0, item.name);
  }
});

test("没有报错字段时看正文判断，认不出的错误不续跑", async () => {
  const { clock, branch, fake, ctx } = setup();
  await startSession(fake, ctx);
  pushAssistant(
    branch,
    { stopReason: "error", errorMessage: "  ", content: [{ type: "text", text: "fetch failed" }] },
    clock.nowMs,
  );
  await settle(fake, ctx);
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

test("Pi 自己还在重试时不安排，一轮彻底结束才安排", async () => {
  const { clock, branch, fake, ctx } = setup();
  await startSession(fake, ctx);
  pushError(branch, "Connection reset by peer", clock.nowMs);

  // Each automatic retry ends with agent_end; no timer may be created there.
  for (let retry = 0; retry < 3; retry++) {
    await fake.emit("agent_end", { type: "agent_end", messages: [branch[branch.length - 1].message] }, ctx);
    assert.equal(clock.timeoutCount, 0);
    clock.advance(200_000);
    assert.equal(fake.messages.length, 0);
  }

  // Only once the run has fully settled may the extension start its own 30 s timer.
  await settle(fake, ctx);
  assert.equal(clock.timeoutCount, 1);
  clock.advance(29_999);
  assert.equal(fake.messages.length, 0);
  clock.advance(1);
  assert.equal(fake.messages.length, 1);
  assert.equal(fake.messages[0].message.customType, "xh_net_resume");
});

test("等待期间用户输入取消本次续跑", async () => {
  const { clock, branch, fake, ctx } = setup();
  await startSession(fake, ctx);
  pushError(branch, "Connection error.", clock.nowMs);
  await settle(fake, ctx);
  assert.equal(clock.timeoutCount, 1);
  clock.advance(10_000);
  await fake.emit("input", { type: "input", text: "我先问个问题", source: "interactive" }, ctx);
  await fake.emit("before_agent_start", { type: "before_agent_start" }, ctx);
  assert.equal(clock.timeoutCount, 0);
  clock.advance(500_000);
  assert.equal(fake.messages.length, 0);

  // Same for a new agent run started before the timer fires.
  pushError(branch, "Connection error.", clock.nowMs);
  await settle(fake, ctx);
  assert.equal(clock.timeoutCount, 1);
  clock.advance(5_000);
  await fake.emit("agent_start", { type: "agent_start" }, ctx);
  clock.advance(500_000);
  assert.equal(fake.messages.length, 0);
});

test("/xh-resume off 取消等待并阻止续跑，on 重新开启", async () => {
  const { clock, branch, fake, ctx, ui } = setup();
  await startSession(fake, ctx);
  assert.equal(fake.commands.has("xh-resume"), true);
  const command = fake.commands.get("xh-resume");

  pushError(branch, "Connection error.", clock.nowMs);
  await settle(fake, ctx);
  assert.equal(clock.timeoutCount, 1);
  await command.handler("off", ctx);
  assert.equal(clock.timeoutCount, 0);
  assert.equal(fake.entries.at(-1).customType, "xh_resume_toggle");
  assert.equal(fake.entries.at(-1).data.enabled, false);
  clock.advance(500_000);
  assert.equal(fake.messages.length, 0);

  // While off, new network failures do not schedule anything.
  pushError(branch, "Connection error.", clock.nowMs);
  await settle(fake, ctx);
  clock.advance(500_000);
  assert.equal(fake.messages.length, 0);
  await command.handler("status", ctx);
  assert.equal(ui.statuses.xh_resume, "自动续跑: 关闭");
  assert.equal(fake.messages.length, 0, "status does not call the model");
  assert.match(ui.notifications.at(-1).message, /关闭/);

  await command.handler("on", ctx);
  assert.equal(fake.entries.at(-1).data.enabled, true);
  pushError(branch, "Connection error.", clock.nowMs);
  await settle(fake, ctx);
  clock.advance(30_000);
  assert.equal(fake.messages.length, 1);
  assert.equal(fake.messages[0].message.details.attempt, 1);

  await command.handler("bogus", ctx);
  assert.equal(ui.notifications.at(-1).level, "warning");
});

test("/xh-resume cancel 只取消这一次等待，下次断网照常续跑", async () => {
  const { clock, branch, fake, ctx, ui } = setup();
  await startSession(fake, ctx);
  const command = fake.commands.get("xh-resume");
  const entriesBefore = fake.entries.length;

  pushError(branch, "Connection error.", clock.nowMs);
  await settle(fake, ctx);
  assert.equal(clock.timeoutCount, 1);
  await command.handler("cancel", ctx);
  assert.equal(clock.timeoutCount, 0);
  assert.equal(fake.entries.length, entriesBefore, "cancel does not persist a toggle entry");
  assert.match(ui.notifications.at(-1).message, /已取消本次等待/);
  clock.advance(500_000);
  assert.equal(fake.messages.length, 0);

  // Next failure still auto-resumes (attempt counter carries on, max 3).
  pushError(branch, "Connection error.", clock.nowMs);
  await settle(fake, ctx);
  assert.equal(clock.timeoutCount, 1);
  clock.advance(120_000);
  assert.equal(fake.messages.length, 1);
  assert.equal(fake.messages[0].message.customType, "xh_net_resume");

  await command.handler("cancel", ctx);
  assert.match(ui.notifications.at(-1).message, /没有等待中/);
});

test("/xh-resume cancel 如实说明续跑和排队提醒", async () => {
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

test("会话恢复后接着已有的次数数，不重复触发；开关会记住", async () => {
  // Branch has a success, then two prior resumes, then a network error.
  const { clock, branch, fake, ctx } = setup();
  pushSuccess(branch, clock.nowMs - 100_000);
  pushCustomMessage(branch, "xh_net_resume", "first", { attempt: 1, max: 3 }, clock.nowMs - 90_000);
  pushCustomMessage(branch, "xh_net_resume", "second", { attempt: 2, max: 3 }, clock.nowMs - 50_000);
  const erroredAt = clock.nowMs;
  pushError(branch, "Connection error.", erroredAt);
  await startSession(fake, ctx);
  assert.equal(fake.messages.length, 0);
  clock.advance(500_000);
  assert.equal(fake.messages.length, 0, "restore itself does not schedule a duplicate");

  // The next settled error uses attempt 3 / 120 s.
  await settle(fake, ctx);
  clock.advance(119_999);
  assert.equal(fake.messages.length, 0);
  clock.advance(1);
  assert.equal(fake.messages.length, 1);
  assert.equal(fake.messages[0].message.details.attempt, 3);
  assert.equal(fake.messages[0].message.details.delayMs, 120_000);
  assert.equal(fake.messages[0].message.details.erroredAt, erroredAt);
  pushCustomMessage(branch, "xh_net_resume", fake.messages[0].message.content, fake.messages[0].message.details, clock.nowMs);
  pushError(branch, "Connection error.", clock.nowMs);
  await settle(fake, ctx);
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

test("等待中的续跑重载后按剩余时间发出，只发一次", async () => {
  const first = setup();
  await startSession(first.fake, first.ctx);
  pushError(first.branch, "Connection error.", START);
  await settle(first.fake, first.ctx);
  await first.fake.emit("session_shutdown", { type: "session_shutdown" }, first.ctx);

  const second = setup({ piAgentRoot: first.root, start: START + 10_000, branch: first.branch });
  await startSession(second.fake, second.ctx);
  second.clock.advance(19_999);
  assert.equal(second.fake.messages.length, 0);
  second.clock.advance(1);
  assert.equal(resumeMessages(second.fake).length, 1);
  assert.equal(resumeMessages(second.fake)[0].message.details.errorMessage, "Connection error.");

  // 发出后再重载，即使分支还没记下这条消息，状态文件里也不再有它。
  const third = setup({ piAgentRoot: first.root, start: START + 40_000, branch: first.branch });
  await startSession(third.fake, third.ctx);
  third.clock.advance(500_000);
  assert.equal(third.fake.messages.length, 0);
});

test("过期不足 10 分钟的续跑补发；更久的丢弃并告警，不显示成已完成", async () => {
  for (const [late, expected] of [[9 * 60_000, 1], [11 * 60_000, 0]]) {
    const first = setup();
    await startSession(first.fake, first.ctx);
    pushError(first.branch, "Connection error.", START);
    await settle(first.fake, first.ctx);
    await first.fake.emit("session_shutdown", { type: "session_shutdown" }, first.ctx);
    const second = setup({ piAgentRoot: first.root, start: START + 30_000 + late, branch: first.branch });
    await startSession(second.fake, second.ctx);
    second.clock.advance(500_000);
    assert.equal(resumeMessages(second.fake).length, expected, String(late));
    if (expected === 0) {
      assert.match(openAlerts(first.root)[0].text, /已过期.*继续/);
      assert.equal(readState(first.root).finalSettled, false);
    }
  }
});

test("重载前被取消、或用户之后说过话的续跑不恢复", async () => {
  const cancelled = setup();
  await startSession(cancelled.fake, cancelled.ctx);
  pushError(cancelled.branch, "Connection error.", START);
  await settle(cancelled.fake, cancelled.ctx);
  await cancelled.fake.commands.get("xh-resume").handler("cancel", cancelled.ctx);

  const spoken = setup();
  await startSession(spoken.fake, spoken.ctx);
  pushError(spoken.branch, "Connection error.", START);
  await settle(spoken.fake, spoken.ctx);
  pushUser(spoken.branch, "先别跑了", START + 1000);

  for (const before of [cancelled, spoken]) {
    const after = setup({ piAgentRoot: before.root, start: START + 5000, branch: before.branch });
    await startSession(after.fake, after.ctx);
    after.clock.advance(500_000);
    assert.equal(after.fake.messages.length, 0);
  }
});
