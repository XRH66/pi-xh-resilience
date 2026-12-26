// 模型错误的分类和等待时间。
import { test } from "node:test";
import assert from "node:assert/strict";
import { classifyModelError, resumeDelayMs, type ModelErrorKind } from "./modelErrors.ts";

const NOW = Date.parse("2026-12-23T00:00:00Z");
const CASES: Record<ModelErrorKind, string[]> = {
  network: ["Connection error.", "fetch failed", "500 Internal Server Error", "status code 504", "Request timed out"],
  rate_limit: [
    "429 Too Many Requests", "Rate limit reached for gpt-x", "ThrottlingException: Rate exceeded, throttled",
    "429 Quota exceeded for quota metric 'Generate Content API requests per minute'",
  ],
  overloaded: ["The model is overloaded", "529 overloaded_error", "503 Service Unavailable", "The server is busy, try again later", "Model is at capacity"],
  quota: [
    "402 Insufficient Balance", "429 You exceeded your current quota, please check your plan and billing details", "429 weekly quota exceeded",
    "insufficient_quota", "You've hit your usage limit", "Your credit balance is too low", "Monthly usage limit reached", "账户余额不足",
  ],
  other: ["", "400 Bad Request", "401 Unauthorized", "invalid api key", "maximum context length exceeded", "unknown model foo", "something else"],
};
for (const [kind, texts] of Object.entries(CASES)) {
  test(`分类：${kind}`, () => {
    for (const text of texts) assert.equal(classifyModelError(text, NOW).kind, kind, text);
  });
}

test("对方说了等多久，就按它说的算", () => {
  const cases: Array<[string, number | undefined]> = [
    ["429 Rate limit reached. Please try again in 1m30s.", 90_000],
    ["429 rate limited, retry-after: 20", 20_000],
    ['{"retry_after_ms": 1500, "error": "rate limit"}', 1_500],
    ["429 Please retry in 36.5s.", 36_500],
    ["usage limit reached, resets in 2 hours and 5 minutes", 7_500_000],
    ["429 limit reached, resets at 2026-12-23T00:05:00Z", 300_000],
    ["429 Too Many Requests", undefined],
    ["503 try again later", undefined],
  ];
  for (const [text, expected] of cases) assert.equal(classifyModelError(text, NOW).retryAfterMs, expected, text);
});

test("等待时间：不早于对方说的，也不早于 30、60、120 秒；额度用完或要等太久就不等", () => {
  assert.deepEqual([1, 2, 3, 9].map((attempt) => resumeDelayMs("fetch failed", attempt, NOW)), [30_000, 60_000, 120_000, 120_000]);
  assert.equal(resumeDelayMs("The model is overloaded", 1, NOW), 30_000);
  assert.equal(resumeDelayMs("429 try again in 5s", 1, NOW), 30_000);
  assert.equal(resumeDelayMs("429 try again in 4m", 1, NOW), 242_000);
  assert.equal(resumeDelayMs("429 try again in 3 hours", 1, NOW), null);
  assert.equal(resumeDelayMs("402 Insufficient Balance", 1, NOW), null);
  assert.equal(resumeDelayMs("usage limit reached, try again in 2 minutes", 1, NOW), 122_000);
  assert.equal(resumeDelayMs("400 Bad Request", 1, NOW), null);
});
