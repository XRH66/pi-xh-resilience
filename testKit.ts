// starter-slice1/extensions/xh-resilience/testKit.ts
// Shared by the tests of this extension: a clock that moves only when told to, a fake Pi, and a session branch to write to.
// Every setup gets its own agent folder; the user's is never touched.

import { after } from "node:test";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { createXhResilience } from "./index.ts";

export const START = 1_800_000_000_000;

const roots: string[] = [];
after(() => {
  for (const root of roots) fs.rmSync(root, { recursive: true, force: true, maxRetries: 3 });
});

export function newRoot(): string {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "xh-resilience-"));
  roots.push(root);
  return root;
}

interface FakeTimer {
  at: number;
  every?: number;
  fn: () => void;
}

export function createFakeClock(start = START) {
  let nowMs = start;
  let nextId = 1;
  let unrefCount = 0;
  const timers = new Map<number, FakeTimer>();
  const add = (fn: () => void, ms: number, every?: number) => {
    const id = nextId++;
    timers.set(id, { at: nowMs + ms, every, fn });
    return { id, unref() { unrefCount += 1; return this; } };
  };
  const remove = (handle: any) => { timers.delete(handle?.id); };
  const count = (repeating: boolean) => [...timers.values()].filter((timer) => (timer.every !== undefined) === repeating).length;
  /** The timer to run next. At the same moment, one-shot timers go before repeating ones. */
  const nextTimer = (until: number) => [...timers].filter(([, timer]) => timer.at <= until)
    .sort(([, a], [, b]) => a.at - b.at || Number(a.every !== undefined) - Number(b.every !== undefined))[0];
  const clock = {
    get nowMs() { return nowMs; },
    get unrefCount() { return unrefCount; },
    get timeoutCount() { return count(false); },
    get intervalCount() { return count(true); },
    advance(ms: number) {
      const target = nowMs + ms;
      for (let due = nextTimer(target); due !== undefined; due = nextTimer(target)) {
        const [id, timer] = due;
        nowMs = timer.at;
        if (timer.every === undefined) timers.delete(id);
        else timer.at += timer.every;
        timer.fn();
      }
      nowMs = target;
    },
  };
  const deps = { now: () => nowMs, setTimeout: (fn: () => void, ms: number) => add(fn, ms), clearTimeout: remove, setInterval: (fn: () => void, ms: number) => add(fn, ms, ms), clearInterval: remove };
  return { clock, deps };
}

export function createFakePi() {
  const handlers = new Map<string, Array<(event: any, ctx: any) => any>>();
  const busHandlers = new Map<string, Array<(payload: any) => any>>();
  const commands = new Map<string, any>();
  const tools = new Map<string, any>();
  const messages: Array<{ message: any; options: any }> = [];
  const entries: Array<{ customType: string; data: any }> = [];
  const subscribe = (map: Map<string, any[]>) => (name: string, handler: any) => {
    map.set(name, [...(map.get(name) ?? []), handler]);
    return () => map.set(name, (map.get(name) ?? []).filter((item) => item !== handler));
  };
  const pi: any = {
    on: subscribe(handlers),
    events: {
      on: subscribe(busHandlers),
      emit(channel: string, payload: any) {
        for (const handler of busHandlers.get(channel) ?? []) handler(payload);
      },
    },
    registerCommand: (name: string, options: any) => commands.set(name, options),
    registerTool: (tool: any) => tools.set(tool.name, tool),
    sendMessage: (message: any, options: any) => messages.push({ message, options }),
    appendEntry: (customType: string, data: any) => entries.push({ customType, data }),
  };
  async function emit(event: string, payload: any, ctx: any) {
    let lastResult: any;
    for (const handler of handlers.get(event) ?? []) lastResult = (await handler(payload, ctx)) ?? lastResult;
    return lastResult;
  }
  return { pi, emit, emitTerminal: (payload: any) => pi.events.emit("pi-background-tasks:terminal:v1", payload), commands, tools, messages, entries };
}

export function createCtx(branch: any[], sessionId: any, idle: { value: boolean }) {
  const ui = {
    notifications: [] as Array<{ message: string; level?: string }>,
    statuses: {} as Record<string, string>,
    notify: (message: string, level?: string) => { ui.notifications.push({ message, level }); },
    setStatus: (key: string, value: string) => { ui.statuses[key] = value; },
  };
  const ctx: any = { cwd: "X:\\proj", sessionManager: { getBranch: () => branch, getSessionId: () => sessionId }, isIdle: () => idle.value, ui };
  return { ctx, ui };
}

export interface SetupOptions {
  start?: number;
  env?: Record<string, string | undefined>;
  statFile?: (p: string) => any;
  piAgentRoot?: string;
  sessionId?: any;
  queryProcessTree?: (pid: number) => any;
  isProcessAlive?: (pid: number) => boolean;
  userValues?: Record<string, unknown>;
  branch?: any[];
  setTimeout?: (fn: () => void, ms: number) => any;
}

/** The extension, loaded into a fake Pi. */
export function setup(options: SetupOptions = {}) {
  const root = options.piAgentRoot ?? newRoot();
  const start = options.start ?? START;
  const { clock, deps } = createFakeClock(start);
  if (options.userValues !== undefined) writeUserConfig(root, options.userValues, start);
  const branch: any[] = options.branch ?? [];
  const idle = { value: true };
  const { ctx, ui } = createCtx(branch, "sessionId" in options ? options.sessionId : "sess-1", idle);
  const fake = createFakePi();
  const logs: string[] = [];
  createXhResilience(fake.pi, {
    ...deps,
    env: options.env ?? {},
    statFile: options.statFile ?? (() => null),
    piAgentRoot: root,
    queryProcessTree: options.queryProcessTree,
    ...(options.isProcessAlive === undefined ? {} : { isProcessAlive: options.isProcessAlive }),
    ...(options.setTimeout === undefined ? {} : { setTimeout: options.setTimeout }),
    log: (message: string) => logs.push(message),
  });
  return { clock, branch, fake, ctx, ui, idle, root, logs };
}

export async function flushAsync(times = 8): Promise<void> {
  for (let i = 0; i < times; i++) await Promise.resolve();
}

// --- Files in the agent folder ---

export const userConfigFile = (root: string) => path.join(root, "xh-config", "xh-resilience.json");
export const stateDir = (root: string) => path.join(root, "xh-arbiter");
const stateFile = (root: string, sessionId: string) => path.join(stateDir(root), sessionId + ".json");

export function writeUserConfig(root: string, values: Record<string, unknown>, mtimeMs?: number): string {
  const file = userConfigFile(root);
  fs.mkdirSync(path.dirname(file), { recursive: true });
  fs.writeFileSync(file, JSON.stringify({ values, updatedAt: 0 }), "utf8");
  if (typeof mtimeMs === "number") fs.utimesSync(file, new Date(mtimeMs), new Date(mtimeMs));
  return file;
}

export const readSchema = (root: string) => JSON.parse(fs.readFileSync(path.join(root, "xh-config", "xh-resilience.schema.json"), "utf8"));

export function writeStateFile(root: string, state: Record<string, unknown>, sessionId = "sess-1"): void {
  fs.mkdirSync(stateDir(root), { recursive: true });
  fs.writeFileSync(stateFile(root, sessionId), JSON.stringify(state), "utf8");
}

export const readState = (root: string, sessionId = "sess-1") => JSON.parse(fs.readFileSync(stateFile(root, sessionId), "utf8"));

export function stateOrNull(root: string, sessionId = "sess-1"): any {
  try {
    return readState(root, sessionId);
  } catch {
    return null;
  }
}

// --- What Pi has written to the session ---

const push = (branch: any[], prefix: string, ts: number, entry: any) => {
  branch.push({ id: `${prefix}-${branch.length}`, parentId: null, timestamp: new Date(ts).toISOString(), ...entry });
};

export function pushAssistant(branch: any[], message: any, ts: number) {
  push(branch, "a", ts, { type: "message", message: { role: "assistant", content: [], stopReason: "stop", timestamp: ts, ...message } });
}

export function pushSuccess(branch: any[], ts: number, stopReason = "stop") {
  pushAssistant(branch, { stopReason }, ts);
}

export function pushError(branch: any[], errorMessage: string, ts: number, extra: any = {}) {
  pushAssistant(branch, { stopReason: "error", errorMessage, ...extra }, ts);
}

export function pushUser(branch: any[], text: string, ts: number) {
  push(branch, "u", ts, { type: "message", message: { role: "user", content: text, timestamp: ts } });
}

export function pushCustomMessage(branch: any[], customType: string, content: any, details: any, ts: number) {
  push(branch, "c", ts, { type: "custom_message", customType, content, display: true, details });
}

export function pushCustomEntry(branch: any[], customType: string, data: any, ts: number) {
  push(branch, "ce", ts, { type: "custom", customType, data });
}

export function pushBgRun(branch: any[], task: any, ts: number) {
  push(branch, "t", ts, {
    type: "message",
    message: { role: "toolResult", toolName: "bg_run", toolCallId: `call-${branch.length}`, content: [{ type: "text", text: `Started background task ${task.name} (${task.id})` }], details: { task }, isError: false, timestamp: ts },
  });
}

export function pushNotification(branch: any[], task: any, ts: number) {
  pushCustomMessage(branch, "background-task-notification", `<background-task-notification>\n  <task-id>${task.id}</task-id>\n  <status>${task.status}</status>\n</background-task-notification>`, task, ts);
}

export function pushAsk(branch: any[], ts: number, question = "要用哪种汇总口径？") {
  push(branch, "ask", ts, {
    type: "message",
    message: { role: "toolResult", toolName: "ask_user", toolCallId: "call-ask", content: [{ type: "text", text: question }], details: { interventionRequired: true, ask: { question } }, isError: false, timestamp: ts },
  });
}

// --- What happens during a run ---

export interface BgRunOptions {
  callId: string;
  taskId: string;
  name?: string;
  pid?: number;
  input?: Record<string, any>;
  isAgent?: boolean;
  notifyOnCompletion?: boolean;
}

export const startSession = (fake: any, ctx: any, reason = "startup") => fake.emit("session_start", { type: "session_start", reason }, ctx);

export const settle = (fake: any, ctx: any) => fake.emit("agent_settled", { type: "agent_settled", aborted: false }, ctx);

export const bgRunInput = (name: string, extra: Record<string, any> = {}): Record<string, any> => ({ command: `echo ${name}`, name, isAgent: false, ...extra });

export const terminalPayload = (id: string, status: string, name?: string) => ({ schema_version: "pi-background-tasks.extension-terminal.v1", task: { id, name: name ?? id, status } });

const bgRunResult = (toolCallId: string, task: any) => ({ type: "tool_result", toolName: "bg_run", toolCallId, isError: false, input: {}, content: [], details: { task } });

export async function emitBgRunCall(fake: any, ctx: any, opts: { callId: string; name: string; input?: Record<string, any> }) {
  const input = opts.input ?? bgRunInput(opts.name);
  await fake.emit("tool_call", { type: "tool_call", toolName: "bg_run", toolCallId: opts.callId, input }, ctx);
  return input;
}

export async function emitBgRunResult(fake: any, ctx: any, { callId, taskId, name = taskId, pid, input = {}, isAgent = false, notifyOnCompletion = true }: BgRunOptions) {
  await fake.emit("tool_result", bgRunResult(callId, {
    id: taskId, name, outputPath: `${taskId}.log`, status: "running", isAgent, notifyOnCompletion,
    triggerOnCompletion: typeof input.triggerOnCompletion === "boolean" ? input.triggerOnCompletion : true,
    ...(pid === undefined ? {} : { pid }),
  }), ctx);
}

export async function startBgRun(fake: any, ctx: any, opts: BgRunOptions) {
  const input = await emitBgRunCall(fake, ctx, { callId: opts.callId, name: opts.name ?? opts.taskId, input: opts.input });
  await emitBgRunResult(fake, ctx, { ...opts, input });
  return input;
}

/** A task that this extension did not see being started. */
export async function emitRunningToolResult(fake: any, ctx: any, { taskId, name = taskId, pid }: { taskId: string; name?: string; pid?: number }) {
  await fake.emit("tool_result", bgRunResult(`direct-${taskId}`, { id: taskId, name, outputPath: `${taskId}.log`, status: "running", isAgent: false, ...(pid === undefined ? {} : { pid }) }), ctx);
}

const messagesOf = (fake: any, customType: string) => fake.messages.filter((entry: any) => entry.message.customType === customType);
export const wakeMessages = (fake: any) => messagesOf(fake, "xh_bg_wake");
export const resumeMessages = (fake: any) => messagesOf(fake, "xh_net_resume");
