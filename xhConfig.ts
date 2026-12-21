// starter-slice1/extensions/xh-resilience/xhConfig.ts
// Extension settings per Scheduling v2 Batch 7 section 7.2 (own copy per extension, no cross-extension import).
// Reads <piAgentRoot>/xh-config/xh-resilience.json (user values, written by the gateway, read-only here),
// resolves user value > environment variable > default, and atomically writes
// <piAgentRoot>/xh-config/xh-resilience.schema.json with the effective values and their sources.

import * as fs from "node:fs";
import * as path from "node:path";

export const EXTENSION_NAME = "xh-resilience";
export const CONFIG_SUBDIR = "xh-config";
export const DEFAULT_COALESCE_MS = 5_000;
export const MAX_COALESCE_MS = 15_000;
export const DEFAULT_STALL_MINUTES = 10;
export const MAX_STALL_MINUTES = 1440;
export const MAX_SILENT_THRESHOLD_MS = 24 * 60 * 60 * 1000;

export type ConfigSource = "file" | "env" | "default";

export interface EffectiveValue<T = any> {
  value: T;
  source: ConfigSource;
}

export interface ResolvedConfig {
  coalesceSeconds: EffectiveValue<number>;
  stallBaseMinutes: EffectiveValue<number>;
  stallGapFactor: EffectiveValue<number>;
  stallProcessCheck: EffectiveValue<boolean>;
  stallEscalate: EffectiveValue<boolean>;
  maxAutoTurns: EffectiveValue<number>;
  resumeAttempts: EffectiveValue<number>;
}

export type ConfigKey = keyof ResolvedConfig;

export interface ConfigItemDef {
  key: ConfigKey;
  label: string;
  help: string;
  type: "number" | "boolean";
  default: number | boolean;
  min?: number;
  max?: number;
  step?: number;
  applies: "next_turn";
}

export const XH_RESILIENCE_ITEMS: ConfigItemDef[] = [
  {
    key: "coalesceSeconds",
    label: "后台完成通知合并（秒）",
    help: "后台任务陆续结束时，先攒这么久再合并唤醒一次。环境变量 XH_BG_COALESCE_MS 按毫秒生效，XH_BG_COALESCE=off 可关闭合并。",
    type: "number",
    default: 5,
    min: 1,
    max: 15,
    step: 1,
    applies: "next_turn",
  },
  {
    key: "stallBaseMinutes",
    label: "默认静默阈值（分钟）",
    help: "没有声明、也学不到任务节奏时，连续这么久没有新输出才算疑似卡住。0 表示关闭卡住检测。环境变量：XH_BG_STALL_MINUTES。",
    type: "number",
    default: 10,
    min: 0,
    max: 1440,
    step: 1,
    applies: "next_turn",
  },
  {
    key: "stallGapFactor",
    label: "按任务节奏放宽的倍数",
    help: "没声明静默时长的任务，阈值取“默认阈值”和“该任务目前最长的输出间隔 × 这个倍数”中较大的一个，最多 24 小时。环境变量：XH_BG_STALL_GAP_FACTOR。",
    type: "number",
    default: 3,
    min: 1,
    max: 10,
    step: 0.1,
    applies: "next_turn",
  },
  {
    key: "stallProcessCheck",
    label: "进程仍在干活就不算卡住",
    help: "静默达到阈值、准备提醒前，隔 30 秒两次检查任务进程树的 CPU 时间和读写字节；还在增长就重新计时，不上报。环境变量：XH_BG_STALL_PROCESS_CHECK。",
    type: "boolean",
    default: true,
    applies: "next_turn",
  },
  {
    key: "stallEscalate",
    label: "同一任务第二次静默只提醒、不唤醒",
    help: "同一任务连续第二段静默不再叫醒模型，改为给你一条“任务疑似卡住，建议停止”的通知；关闭后每段静默照旧唤醒模型。环境变量：XH_BG_STALL_ESCALATE。",
    type: "boolean",
    default: true,
    applies: "next_turn",
  },
  {
    key: "maxAutoTurns",
    label: "连续自动唤醒上限（轮）",
    help: "中间没有用户消息时，连续自动开启的轮次（后台任务唤醒、卡住检测、断线续跑）达到这个数就暂停自动唤醒并提醒你；你发任意消息后清零。环境变量：XH_MAX_AUTO_TURNS。",
    type: "number",
    default: 6,
    min: 1,
    max: 50,
    step: 1,
    applies: "next_turn",
  },
  {
    key: "resumeAttempts",
    label: "断网续跑次数",
    help: "网络类模型错误停下后最多自动续跑几次，依次等待 30、60、120 秒（更多次数仍按 120 秒）。0 表示不续跑。环境变量：XH_RESUME_ATTEMPTS。",
    type: "number",
    default: 3,
    min: 0,
    max: 10,
    step: 1,
    applies: "next_turn",
  },
];

function isRecord(value: unknown): value is Record<string, any> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function clamp(value: number, min: number, max: number): number {
  return Math.min(Math.max(value, min), max);
}

function parseIntEnvBoolean(raw: string | undefined): boolean | undefined {
  if (typeof raw !== "string") return undefined;
  const value = raw.trim().toLowerCase();
  if (value === "") return undefined;
  if (value === "1" || value === "true" || value === "on" || value === "yes") return true;
  if (value === "0" || value === "false" || value === "off" || value === "no") return false;
  return undefined;
}

function readEnvNumber(env: Record<string, string | undefined>, name: string): number | undefined {
  const raw = env?.[name];
  if (typeof raw !== "string" || raw.trim() === "") return undefined;
  const value = Number(raw.trim());
  return Number.isFinite(value) ? value : NaN;
}

function resolveItem(
  def: ConfigItemDef,
  fileValues: Record<string, unknown>,
  env: Record<string, string | undefined>,
  log: (message: string) => void,
): EffectiveValue<any> {
  const hasFileValue = Object.prototype.hasOwnProperty.call(fileValues, def.key) && fileValues[def.key] !== undefined;
  if (hasFileValue) {
    const raw = fileValues[def.key];
    const ok = validateValue(def, raw);
    if (ok) return { value: raw, source: "file" };
    log(`[xh-resilience] 配置项 ${def.key} 的用户值无效（类型不对或越界），已忽略并回退到环境变量或默认值。`);
  }
  const envValue = resolveEnvValue(def, env, log);
  if (envValue !== undefined) return { value: envValue, source: "env" };
  return { value: def.default, source: "default" };
}

function validateValue(def: ConfigItemDef, raw: unknown): boolean {
  if (def.type === "boolean") return typeof raw === "boolean";
  if (typeof raw !== "number" || !Number.isFinite(raw)) return false;
  if (typeof def.min === "number" && raw < def.min) return false;
  if (typeof def.max === "number" && raw > def.max) return false;
  if ((def.key === "maxAutoTurns" || def.key === "resumeAttempts") && !Number.isInteger(raw)) return false;
  return true;
}

function resolveEnvValue(
  def: ConfigItemDef,
  env: Record<string, string | undefined>,
  log: (message: string) => void,
): any {
  const invalid = (name: string): undefined => {
    log(`[xh-resilience] 环境变量 ${name} 的值无效（类型不对或越界），已忽略并回退到默认值。`);
    return undefined;
  };
  switch (def.key) {
    case "coalesceSeconds": {
      const raw = env?.XH_BG_COALESCE_MS;
      if (typeof raw !== "string" || raw.trim() === "") return undefined;
      const value = Number(raw.trim());
      if (!Number.isFinite(value) || value <= 0) return invalid("XH_BG_COALESCE_MS");
      // Legacy XH_BG_COALESCE_MS semantics: milliseconds, clamped to [1 ms, 15 s]; the config item is seconds [1, 15].
      const ms = clamp(Math.floor(value), 1000, MAX_COALESCE_MS);
      return ms / 1000;
    }
    case "stallBaseMinutes": {
      const raw = env?.XH_BG_STALL_MINUTES;
      if (typeof raw !== "string" || raw.trim() === "") return undefined;
      const value = Number(raw.trim());
      if (!Number.isFinite(value) || value < 0 || value > MAX_STALL_MINUTES) return invalid("XH_BG_STALL_MINUTES");
      return value;
    }
    case "stallGapFactor": {
      const value = readEnvNumber(env, "XH_BG_STALL_GAP_FACTOR");
      if (value === undefined) return undefined;
      if (!Number.isFinite(value) || value < 1 || value > 10) return invalid("XH_BG_STALL_GAP_FACTOR");
      return value;
    }
    case "stallProcessCheck": {
      const raw = env?.XH_BG_STALL_PROCESS_CHECK;
      if (typeof raw !== "string" || raw.trim() === "") return undefined;
      const value = parseIntEnvBoolean(raw);
      if (value === undefined) return invalid("XH_BG_STALL_PROCESS_CHECK");
      return value;
    }
    case "stallEscalate": {
      const raw = env?.XH_BG_STALL_ESCALATE;
      if (typeof raw !== "string" || raw.trim() === "") return undefined;
      const value = parseIntEnvBoolean(raw);
      if (value === undefined) return invalid("XH_BG_STALL_ESCALATE");
      return value;
    }
    case "maxAutoTurns": {
      const value = readEnvNumber(env, "XH_MAX_AUTO_TURNS");
      if (value === undefined) return undefined;
      if (!Number.isFinite(value) || !Number.isInteger(value) || value < 1 || value > 50) return invalid("XH_MAX_AUTO_TURNS");
      return value;
    }
    case "resumeAttempts": {
      const value = readEnvNumber(env, "XH_RESUME_ATTEMPTS");
      if (value === undefined) return undefined;
      if (!Number.isFinite(value) || !Number.isInteger(value) || value < 0 || value > 10) return invalid("XH_RESUME_ATTEMPTS");
      return value;
    }
    default:
      return undefined;
  }
}

export function resolveConfig(
  env: Record<string, string | undefined>,
  fileValues: Record<string, unknown>,
  log: (message: string) => void = () => {},
): ResolvedConfig {
  const safeFileValues = isRecord(fileValues) ? fileValues : {};
  const resolved: any = {};
  for (const def of XH_RESILIENCE_ITEMS) {
    resolved[def.key] = resolveItem(def, safeFileValues, env ?? {}, log);
  }
  return resolved as ResolvedConfig;
}

function effectiveMap(config: ResolvedConfig): Record<ConfigKey, EffectiveValue> {
  const out: any = {};
  for (const def of XH_RESILIENCE_ITEMS) {
    const entry = (config as any)[def.key] as EffectiveValue;
    out[def.key] = { value: entry.value, source: entry.source };
  }
  return out;
}

export function buildSchema(
  config: ResolvedConfig,
  writtenAt: number,
): Record<string, any> {
  return {
    extension: EXTENSION_NAME,
    title: "唤醒与卡住检测",
    description: "后台任务结束时唤醒模型、长时间无输出时提醒，连续自动唤醒过多时暂停并通知。",
    version: 1,
    items: XH_RESILIENCE_ITEMS.map((def) => {
      const item: Record<string, any> = {
        key: def.key,
        label: def.label,
        help: def.help,
        type: def.type,
        default: def.default,
      };
      if (def.type === "number") {
        if (def.min !== undefined) item.min = def.min;
        if (def.max !== undefined) item.max = def.max;
        if (def.step !== undefined) item.step = def.step;
      }
      item.applies = def.applies;
      return item;
    }),
    effective: effectiveMap(config),
    writtenAt,
  };
}

export function userConfigPath(piAgentRoot: string): string {
  return path.join(piAgentRoot, CONFIG_SUBDIR, EXTENSION_NAME + ".json");
}

export function schemaFilePath(piAgentRoot: string): string {
  return path.join(piAgentRoot, CONFIG_SUBDIR, EXTENSION_NAME + ".schema.json");
}

export interface ConfigStoreDeps {
  piAgentRoot: string;
  env: Record<string, string | undefined>;
  now: () => number;
  log?: (message: string) => void;
  /** When false, no file is read or written (legacy/minimal hosts such as the old test fake). */
  filesEnabled?: boolean;
}

export interface ConfigStore {
  resolved(): ResolvedConfig;
  maybeReload(): boolean;
  rewriteSchema(): void;
  schemaText(): string;
  fileExists(): boolean;
}

export function createConfigStore(deps: ConfigStoreDeps): ConfigStore {
  const log = (message: string): void => {
    try {
      deps.log?.(message);
    } catch {
      // Logging must never throw.
    }
  };
  const filesEnabled = deps.filesEnabled !== false;
  const env = deps.env ?? {};
  const userFile = userConfigPath(deps.piAgentRoot);
  const schemaFile = schemaFilePath(deps.piAgentRoot);
  let current: ResolvedConfig | null = null;
  let lastSignature: string | null = null;
  let tmpCounter = 0;

  function signatureOf(): string {
    if (!filesEnabled) return "disabled";
    try {
      const stat = fs.statSync(userFile);
      return `present:${stat.mtimeMs}`;
    } catch {
      return "missing";
    }
  }

  function readUserValues(): Record<string, unknown> {
    if (!filesEnabled) return {};
    let text: string;
    try {
      text = fs.readFileSync(userFile, "utf8");
    } catch (err: any) {
      if (!(err && err.code === "ENOENT")) {
        log(`[xh-resilience] 读取配置失败，按环境变量与默认值处理：${err instanceof Error ? err.message : String(err)}`);
      }
      return {};
    }
    try {
      const parsed = JSON.parse(text);
      if (!isRecord(parsed)) {
        log("[xh-resilience] 配置文件格式不对，按环境变量与默认值处理。");
        return {};
      }
      if (parsed.values === undefined) return {};
      if (!isRecord(parsed.values)) {
        log("[xh-resilience] 配置文件 values 不是对象，按环境变量与默认值处理。");
        return {};
      }
      return parsed.values;
    } catch {
      log("[xh-resilience] 配置文件损坏或不是合法 JSON，按环境变量与默认值处理。");
      return {};
    }
  }

  function writeSchemaAtomic(): void {
    if (!filesEnabled || current === null) return;
    const full = buildSchema(current, deps.now());
    const dir = path.dirname(schemaFile);
    const tmp = path.join(dir, path.basename(schemaFile) + "." + process.pid + "." + ++tmpCounter + ".tmp");
    try {
      fs.mkdirSync(dir, { recursive: true });
      fs.writeFileSync(tmp, JSON.stringify(full, null, 2) + "\n", "utf8");
      fs.renameSync(tmp, schemaFile);
    } catch (err: any) {
      try {
        fs.unlinkSync(tmp);
      } catch {
        // Best-effort cleanup.
      }
      log(`[xh-resilience] 写说明文件失败：${err instanceof Error ? err.message : String(err)}`);
    }
  }

  function scan(): boolean {
    const signature = signatureOf();
    if (lastSignature !== null && signature === lastSignature) return false;
    lastSignature = signature;
    const fileValues = readUserValues();
    const previousKey = current === null ? null : JSON.stringify(effectiveMap(current));
    current = resolveConfig(env, fileValues, log);
    const nextKey = JSON.stringify(effectiveMap(current));
    writeSchemaAtomic();
    return previousKey !== nextKey;
  }

  // Initial load: resolve config and write the schema immediately.
  scan();
  if (current === null) current = resolveConfig(env, {}, log);

  return {
    resolved(): ResolvedConfig {
      return current as ResolvedConfig;
    },
    maybeReload(): boolean {
      return scan();
    },
    rewriteSchema(): void {
      writeSchemaAtomic();
    },
    schemaText(): string {
      return JSON.stringify(buildSchema(current as ResolvedConfig, deps.now()), null, 2) + "\n";
    },
    fileExists(): boolean {
      if (!filesEnabled) return false;
      try {
        return fs.statSync(userFile).isFile();
      } catch {
        return false;
      }
    },
  };
}
