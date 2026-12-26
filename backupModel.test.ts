// 出错后是等一会儿、换模型，还是停下。
// Run: node --test starter-slice1/extensions/xh-resilience/backupModel.test.ts
import test from "node:test";
import assert from "node:assert/strict";
import { createXhResilience } from "./index.ts";

const START = 1_800_000_000_000;
const MODELS: Record<string, { provider: string; id: string; contextWindow: number }> = {
  "p/main": { provider: "p", id: "main", contextWindow: 200_000 },
  "p/backup": { provider: "p", id: "backup", contextWindow: 100_000 },
  "p/strong": { provider: "p", id: "strong", contextWindow: 200_000 },
};

async function setup(options: { backup?: string; attempts?: string; tokens?: number; hasKey?: boolean } = {}) {
  const handlers = new Map<string, any[]>();
  const branch: any[] = [];
  const sent: any[] = [];
  const notices: string[] = [];
  const timers: Array<{ at: number; fn: () => void }> = [];
  let now = START;
  const ctx: any = {
    model: MODELS["p/main"],
    modelRegistry: { find: (provider: string, id: string) => MODELS[provider + "/" + id], getAvailable: () => Object.values(MODELS) },
    getContextUsage: () => ({ tokens: options.tokens ?? 1_000 }),
    isIdle: () => true,
    ui: { notify: (text: string) => notices.push(text), setStatus: () => {} },
    sessionManager: { getBranch: () => branch, getSessionId: () => null },
  };
  let whenSwitching = () => {};
  const pi: any = {
    on: (name: string, handler: any) => handlers.set(name, [...(handlers.get(name) ?? []), handler]),
    events: { on: () => () => {} },
    registerCommand: () => {},
    appendEntry: () => {},
    sendMessage: (message: any) => {
      sent.push(message);
      branch.push({ type: "custom_message", ...message });
    },
    async setModel(model: any) {
      if (options.hasKey === false) return false;
      ctx.model = model;
      whenSwitching();
      return true;
    },
  };
  createXhResilience(pi, {
    now: () => now,
    setTimeout: (fn, ms) => {
      const timer = { at: now + ms, fn };
      timers.push(timer);
      return timer;
    },
    clearTimeout: (handle) => {
      const index = timers.indexOf(handle);
      if (index >= 0) timers.splice(index, 1);
    },
    setInterval: () => null,
    clearInterval: () => {},
    statFile: () => null,
    env: { XH_BACKUP_MODEL: options.backup ?? "", XH_RESUME_ATTEMPTS: options.attempts ?? "3" },
  });
  const emit = async (name: string, event: any = {}) => {
    for (const handler of handlers.get(name) ?? []) await handler({ type: name, ...event }, ctx);
  };
  await emit("session_start");
  return {
    ctx,
    sent,
    notices,
    emit,
    during: (fn: () => void) => { whenSwitching = fn; },
    /** 这一轮以出错收尾。 */
    async fail(errorMessage: string, model = `${ctx.model.provider}/${ctx.model.id}`) {
      const [provider, id] = model.split("/");
      branch.push({ type: "message", message: { role: "assistant", stopReason: "error", errorMessage, provider, model: id, timestamp: now } });
      await emit("agent_settled", { aborted: false });
    },
    /** 走过这么多毫秒，返回这段时间里发出的续跑消息。 */
    advance(ms: number) {
      const before = sent.length;
      now += ms;
      for (const timer of timers.filter((item) => item.at <= now)) {
        timers.splice(timers.indexOf(timer), 1);
        timer.fn();
      }
      return sent.slice(before);
    },
  };
}

test("限流：对方说等多久就等多久，文字写明原因", async () => {
  const s = await setup();
  await s.fail("429 Rate limit reached. Please try again in 90s");
  assert.equal(s.advance(91_000).length, 0);
  const [message] = s.advance(1_000);
  assert.equal(message.content, "模型限流后自动续跑（第 1/3 次）。请从中断处继续，不要重复已完成的步骤。");
  assert.equal(message.details.switchedTo, undefined);
});

test("额度用完：填了备用模型就立刻换过去继续", async () => {
  const s = await setup({ backup: "p/backup" });
  await s.fail("402 Insufficient Balance");
  const [message] = s.advance(0);
  assert.equal(s.ctx.model.id, "backup");
  assert.equal(message.details.switchedTo, "p/backup");
  assert.match(message.content, /^原来的模型暂时不能用，已换用 p\/backup 自动续跑。/);
  assert.deepEqual(s.notices, ["额度用完，已换用 p/backup 继续。"]);
  await s.fail("402 Insufficient Balance");
  assert.equal(s.advance(600_000).length, 0, "备用模型也用完就停下");
});

test("额度用完：没填、没密钥、窗口装不下时停下", async () => {
  for (const options of [{}, { backup: "p/backup", hasKey: false }, { backup: "p/backup", tokens: 90_000 }, { backup: "p/missing" }, { backup: "p/main" }]) {
    const s = await setup(options);
    await s.fail("402 Insufficient Balance");
    assert.equal(s.advance(600_000).length, 0, JSON.stringify(options));
    assert.equal(s.ctx.model.id, "main");
  }
});

test("续跑次数用完后换备用模型；续跑关着或设成 0 时不换", async () => {
  const s = await setup({ backup: "p/backup", attempts: "1" });
  await s.fail("Connection error.");
  assert.equal(s.advance(30_000).length, 1);
  await s.fail("Connection error.");
  assert.equal(s.advance(0)[0].details.switchedTo, "p/backup");
  const off = await setup({ backup: "p/backup", attempts: "0" });
  await off.fail("402 Insufficient Balance");
  assert.equal(off.advance(600_000).length, 0);
  assert.equal(off.ctx.model.id, "main");
});

test("出错的是临时换用的强模型、现在已经换回：用原来的模型直接继续", async () => {
  const s = await setup();
  await s.fail("402 Insufficient Balance", "p/strong");
  assert.equal(s.advance(0)[0].details.switchedTo, "p/main");
  assert.equal(s.ctx.model.id, "main");
});

test("换模型的同时用户发了消息：不再自动续跑", async () => {
  const s = await setup({ backup: "p/backup" });
  s.during(() => void s.emit("input", { text: "我来", source: "interactive" }));
  await s.fail("402 Insufficient Balance");
  assert.equal(s.advance(600_000).length, 0);
});

test("其他错误不续跑也不换", async () => {
  const s = await setup({ backup: "p/backup" });
  await s.fail("400 Bad Request");
  assert.equal(s.advance(600_000).length, 0);
  assert.equal(s.ctx.model.id, "main");
});
