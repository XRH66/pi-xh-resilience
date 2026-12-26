// 哪些自动轮次算有进展，以及上限怎么数。
// Run: node --test starter-slice1/extensions/xh-resilience/progress.test.ts
import test, { after } from "node:test";
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { createArbiter, TOTAL_TURNS_FACTOR } from "./arbiter.ts";
import { madeProgressSinceWake } from "./progress.ts";

const wake = (...statuses: string[]) => ({
  type: "custom_message",
  customType: "xh_bg_wake",
  details: { tasks: statuses.map((status, index) => ({ id: "t" + index, name: "t" + index, status })) },
});
const tool = (toolName: string, isError = false) => ({ type: "message", message: { role: "toolResult", toolName, isError } });
const board = (...statuses: string[]) => ({ type: "custom", customType: "orch_task_state", data: { tasks: statuses.map((status) => ({ status })) } });

test("进展：后台任务跑成了、改成了文件、清单里又关掉一项", () => {
  assert.equal(madeProgressSinceWake([wake("completed")]), true);
  assert.equal(madeProgressSinceWake([wake("failed", "completed")]), true);
  assert.equal(madeProgressSinceWake([wake("failed"), tool("edit")]), true);
  assert.equal(madeProgressSinceWake([wake("failed"), tool("write")]), true);
  assert.equal(madeProgressSinceWake([board("in_progress", "pending"), wake("failed"), board("completed", "pending")]), true);
  assert.equal(madeProgressSinceWake([wake("failed"), board("completed")]), true, "之前没有清单");
});

test("没进展：只读、改失败、清单没变，或最后一次自动消息之前才有动静", () => {
  assert.equal(madeProgressSinceWake([]), false);
  assert.equal(madeProgressSinceWake([tool("edit")]), false, "没有自动消息");
  assert.equal(madeProgressSinceWake([wake("failed"), tool("read"), tool("bash"), tool("edit", true)]), false);
  assert.equal(madeProgressSinceWake([board("completed", "pending"), wake("failed"), board("completed", "pending")]), false);
  assert.equal(madeProgressSinceWake([wake("completed"), tool("edit"), { type: "custom_message", customType: "xh_net_resume" }]), false);
});

const roots: string[] = [];
after(() => roots.forEach((root) => fs.rmSync(root, { recursive: true, force: true })));

function setup() {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "xh-progress-"));
  roots.push(root);
  const branch: any[] = [];
  const ctx = { sessionManager: { getSessionId: () => "s1", getBranch: () => branch } };
  let sent = 0;
  const arbiter = createArbiter({
    now: () => 1_000,
    setTimeout: () => null,
    clearTimeout: () => {},
    piAgentRoot: root,
    sendMessage(message) {
      sent += 1;
      branch.push({ type: "custom_message", ...message });
    },
  });
  arbiter.setContext(ctx);
  arbiter.setLimits({ maxAutoTurns: 2 });
  let id = 0;
  /** 一个后台任务结束并被唤醒处理一轮；返回这一次有没有发出去。 */
  const round = (status: "completed" | "failed"): boolean => {
    id += 1;
    arbiter.enqueueTerminal({ taskId: "t" + id, name: "job", status });
    const went = arbiter.pump(ctx, branch);
    arbiter.onSettled(undefined, ctx, branch);
    return went;
  };
  const state = () => JSON.parse(fs.readFileSync(path.join(root, "xh-arbiter", "s1.json"), "utf8"));
  return { arbiter, ctx, branch, round, state, sent: () => sent };
}

test("一直有进展就不受连续上限限制，但总数有上限", () => {
  const { round, state, sent } = setup();
  const most = 2 * TOTAL_TURNS_FACTOR;
  for (let i = 0; i < most; i++) assert.equal(round("completed"), true, "第 " + (i + 1) + " 轮");
  assert.equal(round("completed"), false);
  assert.equal(sent(), most);
  assert.equal(state().paused, "budget");
  assert.equal(state().alerts[0].text, `自动唤醒已累计 ${most} 轮，已暂停，等你处理`);
});

test("没进展连着数；中间有一轮有进展就重新数", () => {
  const { round, state } = setup();
  assert.equal(round("failed"), true);
  assert.equal(round("completed"), true);
  assert.equal(state().autoTurns, 0);
  assert.equal(state().autoTurnsTotal, 2);
  assert.equal(round("failed"), true);
  assert.equal(round("failed"), true);
  assert.equal(round("failed"), false);
  assert.equal(state().alerts[0].text, "自动唤醒连续 2 轮没有进展，已暂停，等你处理");
});

test("重启后接着数总数；旧的状态文件没有总数时按连续数算", () => {
  const { arbiter, ctx, branch, round, state } = setup();
  round("completed");
  round("failed");
  arbiter.restoreFromState(ctx, branch);
  arbiter.finalizeRestore(branch);
  assert.deepEqual([state().autoTurns, state().autoTurnsTotal], [1, 2]);
  const old = state();
  delete old.autoTurnsTotal;
  const file = path.join(roots.at(-1)!, "xh-arbiter", "s1.json");
  fs.writeFileSync(file, JSON.stringify(old));
  arbiter.restoreFromState(ctx, branch);
  arbiter.finalizeRestore(branch);
  assert.deepEqual([state().autoTurns, state().autoTurnsTotal], [1, 1]);
  arbiter.onUserMessage(ctx);
  assert.deepEqual([state().autoTurns, state().autoTurnsTotal], [0, 0]);
});
