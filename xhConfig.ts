// starter-slice1/extensions/xh-resilience/xhConfig.ts
// 本扩展的设置项。读取、校验、写 schema 都在共用的 extensionSettings.ts。

import type { SettingOption, SettingsDefinition } from "./extensionSettings.ts";

export interface ResilienceValues {
  coalesceSeconds: number;
  stallBaseMinutes: number;
  stallGapFactor: number;
  stallProcessCheck: boolean;
  stallEscalate: boolean;
  maxAutoTurns: number;
  resumeAttempts: number;
  backupModel: string;
}

export const NO_BACKUP_OPTION: SettingOption = { value: "", label: "不换" };

/** 环境变量按毫秒写，设置项按秒；超出 1–15 秒的收到边界上。 */
function coalesceSecondsFromMs(raw: string): number | undefined {
  const ms = Math.floor(Number(raw));
  return ms > 0 ? Math.min(Math.max(ms, 1_000), 15_000) / 1000 : undefined;
}

/** “额度用完换用的模型”的可选项跟着当前可用的模型变，所以每次现拼。 */
export function resilienceSettings(modelOptions: SettingOption[]): SettingsDefinition {
  return {
    extension: "xh-resilience",
    title: "唤醒与卡住检测",
    description: "后台任务结束时唤醒模型、长时间无输出时提醒，连续自动唤醒过多时暂停并通知。",
    items: [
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
        env: "XH_BG_COALESCE_MS",
        parseEnv: coalesceSecondsFromMs,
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
        env: "XH_BG_STALL_MINUTES",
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
        env: "XH_BG_STALL_GAP_FACTOR",
      },
      {
        key: "stallProcessCheck",
        label: "进程仍在干活就不算卡住",
        help: "静默达到阈值、准备提醒前，隔 30 秒两次检查任务进程树的 CPU 时间和读写字节；还在增长就重新计时，不上报。环境变量：XH_BG_STALL_PROCESS_CHECK。",
        type: "boolean",
        default: true,
        applies: "next_turn",
        env: "XH_BG_STALL_PROCESS_CHECK",
      },
      {
        key: "stallEscalate",
        label: "同一任务第二次静默只提醒、不唤醒",
        help: "同一任务连续第二段静默不再叫醒模型，改为给你一条“任务疑似卡住，建议停止”的通知；关闭后每段静默照旧唤醒模型。环境变量：XH_BG_STALL_ESCALATE。",
        type: "boolean",
        default: true,
        applies: "next_turn",
        env: "XH_BG_STALL_ESCALATE",
      },
      {
        key: "maxAutoTurns",
        label: "自动唤醒上限（轮）",
        help: "中间没有用户消息时，自动开启的轮次连续这么多轮没有进展就暂停并提醒你；有进展会重新计数，总共最多 10 倍。你发任意消息后清零。环境变量：XH_MAX_AUTO_TURNS。",
        type: "number",
        default: 6,
        min: 1,
        max: 50,
        step: 1,
        applies: "next_turn",
        env: "XH_MAX_AUTO_TURNS",
        integer: true,
      },
      {
        key: "resumeAttempts",
        label: "出错续跑次数",
        help: "因断网、限流或模型服务繁忙停下后最多自动续跑几次，依次等待 30、60、120 秒，对方要求等更久时按对方的来。0 表示不续跑。环境变量：XH_RESUME_ATTEMPTS。",
        type: "number",
        default: 3,
        min: 0,
        max: 10,
        step: 1,
        applies: "next_turn",
        env: "XH_RESUME_ATTEMPTS",
        integer: true,
      },
      {
        key: "backupModel",
        label: "额度用完换用的模型",
        help: "额度用完或续跑次数用尽时，这个会话换用它继续。环境变量：XH_BACKUP_MODEL。",
        type: "model",
        options: modelOptions,
        default: "",
        applies: "next_turn",
        env: "XH_BACKUP_MODEL",
      },
    ],
  };
}
