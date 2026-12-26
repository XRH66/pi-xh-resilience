// modelErrors.ts
// 模型请求失败是哪一类、该等多久再试。xh-resilience 据此自动续跑，界面据此显示倒计时，所以两边各带一份，
// 内容必须一致（tools/gateway/sharedCopies.test.mjs 会检查）。只有纯函数，不引用别的文件。

export type ModelErrorKind = "network" | "rate_limit" | "overloaded" | "quota" | "other";

export interface ModelErrorInfo {
  kind: ModelErrorKind;
  /** 对方要求等多久；没说就没有这一项。 */
  retryAfterMs?: number;
}

export const RESUME_DELAYS_MS: readonly number[] = [30_000, 60_000, 120_000];
/** 要等得比这更久，就不自己等了。 */
export const MAX_RESUME_WAIT_MS = 10 * 60_000;
/** 比对方说的时间多等一点，免得正好卡在边上。 */
const RETRY_MARGIN_MS = 2_000;

const HTTP_STATUS_PATTERNS: readonly RegExp[] = [
  /\b(?:status(?:\s*code)?|http(?:\/\d(?:\.\d)?)?|error\s*code|code)\s*[:=]?\s*([45]\d\d)\b/i,
  /\b([45]\d\d)\s+(?:bad request|unauthorized|forbidden|not found|method not allowed|request timeout|conflict|payload too large|unsupported media type|unprocessable|too many requests|internal server error|bad gateway|service unavailable|gateway timeout)\b/i,
  /^\s*(?:error\s*[:-]?\s*)?([45]\d\d)\b/,
];

export function modelErrorHttpStatus(text: string): number | undefined {
  for (const pattern of HTTP_STATUS_PATTERNS) {
    const status = Number(pattern.exec(text)?.[1]);
    if (Number.isFinite(status)) return status;
  }
  return undefined;
}

/** 钱或额度用完了，等几分钟没有用。 */
const QUOTA_PATTERN = /insufficient[_ ]?(?:quota|balance|credits?|funds)|quota (?:exceeded|reached|exhausted)|exceeded your (?:current )?quota|out of (?:budget|credits?)|credit balance|billing|payment required|usage[_ ]?limit|(?:daily|weekly|monthly|per[- _]?day|5[- ]?hour)[^.\n]{0,24}(?:limit|quota)|余额不足|欠费|额度(?:已|不足|用)/i;
/** 按秒、按分钟算的限制，过一会儿就好；有的模型服务也把它叫 quota。 */
const SHORT_WINDOW_PATTERN = /per[-_ ]?(?:second|minute)|\b[rt]pm\b/i;
const RATE_LIMIT_PATTERN = /rate[-_ ]?limit|too many requests|throttl/i;
const OVERLOADED_PATTERN = /overloaded|at capacity|server[_ ]?(?:is[_ ])?busy|high demand|service unavailable|temporarily unavailable/i;
const OTHER_PATTERN = /authentication|unauthori[sz]ed|invalid[ _-]?api[ _-]?key|api key[^\n]*(?:invalid|missing|required)|permission denied|insufficient[_ ]permission|forbidden|not configured|no auth(?:entication)?|login required|bad request|invalid[_ ]request(?:[_ ]error)?|context[_ ]length|maximum context|model[^\n]*not found|unknown model|unsupported model/i;
const NETWORK_PATTERN = /connection (?:error|reset|refused|closed|aborted|terminated|failed|timed out)|connectionerror|econnreset|econnrefused|etimedout|enotfound|eai_again|epipe|ehostunreach|enetunreach|socket hang up|fetch failed|network (?:error|is unreachable|unreachable|timeout)|net::err_|und_err_|other side closed|premature close|stream (?:closed|ended)|getaddrinfo|dns|tls|ssl|certificate|timed out|timeout|offline|disconnected/i;

const UNIT_MS: Readonly<Record<string, number>> = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 };
const DURATION = String.raw`(\d+(?:\.\d+)?)\s*(ms|milliseconds?|s(?:ec(?:ond)?s?)?|m(?:in(?:ute)?s?)?|h(?:(?:ou)?rs?)?|d(?:ays?)?)(?![a-z])`;

function unitMs(unit: string): number {
  const name = unit.toLowerCase();
  return UNIT_MS[/^(?:ms|milli)/.test(name) ? "ms" : name.charAt(0)] ?? 1_000;
}

/** “try again in 1m30s”“retry-after: 20”“resets at 2026-01-01T00:00:00Z” 里说的时间。 */
function retryAfterMs(text: string, now: number): number | undefined {
  const spoken = new RegExp(String.raw`(?:again|retry(?:ing)?|resets?|available|wait)\b[^.\n\d]{0,24}((?:${DURATION}\s*(?:and\s*|,\s*)?)+)`, "i").exec(text)?.[1];
  if (spoken !== undefined) {
    let total = 0;
    for (const part of spoken.matchAll(new RegExp(DURATION, "gi"))) total += Number(part[1]) * unitMs(part[2] ?? "s");
    return total;
  }
  const header = /retry[-_ ]?after(?:[-_ ]?(ms))?["']?\s*[:=]?\s*["']?(\d+(?:\.\d+)?)/i.exec(text);
  if (header !== null) return Number(header[2]) * (header[1] === undefined ? 1_000 : 1);
  const at = Date.parse(/resets?(?:[-_ ]?at)?[^\d\n]{0,12}(\d{4}-\d\d-\d\dT[\d:.]+(?:Z|[+-]\d\d:?\d\d))/i.exec(text)?.[1] ?? "");
  return Number.isFinite(at) ? Math.max(0, at - now) : undefined;
}

function errorKind(text: string): ModelErrorKind {
  const status = modelErrorHttpStatus(text);
  if (status === 402 || (QUOTA_PATTERN.test(text) && !SHORT_WINDOW_PATTERN.test(text))) return "quota";
  if (status === 429 || (status === undefined && RATE_LIMIT_PATTERN.test(text))) return "rate_limit";
  if (status === 503 || status === 529 || (status === undefined && OVERLOADED_PATTERN.test(text))) return "overloaded";
  if (status !== undefined) return status === 408 || status >= 500 ? "network" : "other";
  if (OTHER_PATTERN.test(text)) return "other";
  return NETWORK_PATTERN.test(text) ? "network" : "other";
}

/** `now` 是出错的时刻，用来把“几点恢复”换算成还要等多久。 */
export function classifyModelError(text: string, now: number): ModelErrorInfo {
  const kind = errorKind(text);
  const wait = kind === "other" ? undefined : retryAfterMs(text, now);
  return wait === undefined ? { kind } : { kind, retryAfterMs: wait };
}

/** 第 `attempt` 次自动续跑前等多久；null 表示等也没用，或要等太久。 */
export function resumeDelayMs(text: string, attempt: number, now: number): number | null {
  const { kind, retryAfterMs: asked } = classifyModelError(text, now);
  if (kind === "other") return null;
  const standard = RESUME_DELAYS_MS[Math.min(attempt, RESUME_DELAYS_MS.length) - 1] ?? 30_000;
  if (asked !== undefined) return asked > MAX_RESUME_WAIT_MS ? null : Math.max(standard, asked + RETRY_MARGIN_MS);
  return kind === "quota" ? null : standard;
}

/** 过一会儿自己能好的错误：断网、限流、过载。 */
export function isTransientModelError(text: string, now = Date.now()): boolean {
  return resumeDelayMs(text, 1, now) !== null;
}
