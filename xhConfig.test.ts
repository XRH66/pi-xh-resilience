// 设置从哪里来、什么时候重读。运行：node --test xhConfig.test.ts
import test from "node:test";
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as path from "node:path";
import { START, newRoot, setup, userConfigFile, writeUserConfig, readSchema, readState, startSession, settle, bgRunInput, terminalPayload, emitBgRunResult, emitRunningToolResult, wakeMessages } from "./testKit.ts";

test("加载时写出设置说明：每项都有中文名称和解释，当前值来自默认", () => {
  const { root, clock, fake, ctx } = setup();
  const schema = readSchema(root);
  assert.equal(schema.extension, "xh-resilience");
  assert.equal(typeof schema.title, "string");
  assert.ok(schema.title.length > 0);
  assert.equal(typeof schema.description, "string");
  assert.equal(schema.version, 1);
  assert.equal(schema.writtenAt, START);
  assert.deepEqual(schema.items.map((item: any) => item.key), [
    "coalesceSeconds",
    "stallBaseMinutes",
    "stallGapFactor",
    "stallProcessCheck",
    "stallEscalate",
    "maxAutoTurns",
    "resumeAttempts",
    "backupModel",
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
    backupModel: { value: "", source: "default" },
  });
  // session_start rewrites schema with fresh writtenAt.
  clock.advance(5000);
  return startSession(fake, ctx).then(() => {
    assert.equal(readSchema(root).writtenAt, START + 5000);
    const files = fs.readdirSync(path.join(root, "xh-config")).sort();
    assert.deepEqual(files, ["xh-resilience.schema.json"], "只有说明文件，无残留 tmp");
  });
});

test("环境变量生效，包括按毫秒换算的合并窗口", () => {
  const { root } = setup({
    env: {
      XH_BG_STALL_MINUTES: "30",
      XH_BG_COALESCE_MS: "2500",
      XH_BG_STALL_GAP_FACTOR: "2",
      XH_BG_STALL_PROCESS_CHECK: "off",
      XH_BG_STALL_ESCALATE: "0",
      XH_MAX_AUTO_TURNS: "4",
      XH_RESUME_ATTEMPTS: "2",
      XH_BACKUP_MODEL: "p/backup",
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
    backupModel: { value: "p/backup", source: "env" },
  });
});

test("用户设的值优先于环境变量；下一轮开始前读到新值并立刻生效", async () => {
  const root = newRoot();
  writeUserConfig(root, { stallBaseMinutes: 30, coalesceSeconds: 10, maxAutoTurns: 2 }, START);
  const { clock, fake, ctx, root: r } = setup({
    piAgentRoot: root,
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
  writeUserConfig(root, { stallBaseMinutes: 1, maxAutoTurns: 1 }, START + 300_001);
  await fake.emit("before_agent_start", { type: "before_agent_start", messageType: "user", prompt: "继续" }, ctx);
  schema = readSchema(root);
  assert.deepEqual(schema.effective.stallBaseMinutes, { value: 1, source: "file" });
  assert.deepEqual(schema.effective.maxAutoTurns, { value: 1, source: "file" });
  assert.deepEqual(schema.effective.coalesceSeconds, { value: 3, source: "env" }, "被删掉的项回退到环境变量");
  assert.equal(schema.writtenAt, clock.nowMs);
  assert.equal(readState(root).maxAutoTurns, 1);
  await settle(fake, ctx);
  clock.advance(30_000); // watchdog tick now uses 1 minute threshold
  assert.equal(wakeMessages(fake).length, 1, "改完下一轮生效");
  assert.equal(wakeMessages(fake)[0].message.details.stalls[0].thresholdMs, 60_000);
  assert.equal(readState(root).maxAutoTurns, 1);
});

test("用户的设置文件没变就不重读；一轮结束时也会看一眼", async () => {
  const root = newRoot();
  const file = writeUserConfig(root, { stallBaseMinutes: 30 }, START);
  const { fake, ctx, root: r, clock } = setup({ piAgentRoot: root });
  assert.deepEqual(readSchema(root).effective.stallBaseMinutes, { value: 30, source: "file" });
  // Change content, restore the same mtime: must not be re-read.
  fs.writeFileSync(file, JSON.stringify({ values: { stallBaseMinutes: 12 }, updatedAt: 0 }, null, 2) + "\n", "utf8");
  fs.utimesSync(file, new Date(START), new Date(START));
  await fake.emit("before_agent_start", { type: "before_agent_start", messageType: "user", prompt: "hi" }, ctx);
  assert.deepEqual(readSchema(root).effective.stallBaseMinutes, { value: 30, source: "file" }, "mtime 未变不重读");
  // New mtime: agent_settled re-reads.
  clock.advance(1000);
  fs.utimesSync(file, new Date(START + 1000), new Date(START + 1000));
  await settle(fake, ctx);
  assert.deepEqual(readSchema(root).effective.stallBaseMinutes, { value: 12, source: "file" });
  assert.equal(readSchema(root).writtenAt, START + 1000);
});

test("用户设的值越界或类型不对：忽略那一项，退回环境变量或默认，并记日志", () => {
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
      backupModel: "没有斜杠",
      unknownKey: 1,
    },
  );
  const { logs } = setup({
    piAgentRoot: root,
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
    backupModel: { value: "", source: "default" },
  });
  for (const key of ["coalesceSeconds", "stallBaseMinutes", "stallGapFactor", "stallProcessCheck", "stallEscalate", "maxAutoTurns", "resumeAttempts", "backupModel"]) {
    assert.ok(logs.some((line) => line.includes(key)), "应记录无效配置项: " + key);
  }
});

test("用户的设置文件坏了不报错；修好后恢复", async () => {
  const root = newRoot();
  const file = userConfigFile(root);
  fs.mkdirSync(path.dirname(file), { recursive: true });
  fs.writeFileSync(file, "{ this is not json", "utf8");
  fs.utimesSync(file, new Date(START), new Date(START));
  const { root: r, logs, fake, ctx, clock } = setup({ piAgentRoot: root, env: { XH_BG_STALL_MINUTES: "12" } });
  const schema = readSchema(root);
  assert.deepEqual(schema.effective.stallBaseMinutes, { value: 12, source: "env" });
  assert.deepEqual(schema.effective.coalesceSeconds, { value: 5, source: "default" });
  assert.ok(logs.some((line) => line.includes("损坏") || line.includes("无法解析") || line.includes("格式")));
  fs.writeFileSync(file, JSON.stringify({ values: { stallBaseMinutes: 7 }, updatedAt: 0 }, null, 2) + "\n", "utf8");
  fs.utimesSync(file, new Date(START + 100), new Date(START + 100));
  clock.advance(100);
  await fake.emit("before_agent_start", { type: "before_agent_start", messageType: "user", prompt: "hi" }, ctx);
  assert.deepEqual(readSchema(root).effective.stallBaseMinutes, { value: 7, source: "file" });
});

test("环境变量关了合并唤醒时，用户设的合并窗口不起作用", async () => {
  const root = newRoot();
  writeUserConfig(root, { coalesceSeconds: 10 }, START);
  const { fake, ctx, clock } = setup({
    piAgentRoot: root,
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
