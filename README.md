# pi-xh-resilience

> 网络出错后自动续跑、后台任务卡住告警、多个后台任务结束时合并唤醒。
>
> Auto-resume after network errors, background-task stall watchdog and coalesced task wake-ups for Pi.

本扩展来自 X Harness 桌面应用（基于 Pi 的 Windows 桌面端）。下面列的功能单独安装也能用；X Harness 会额外读取它写的状态文件，在界面上显示。

## 功能

- 自动续跑：模型调用因网络类错误中断、Pi 完全停下后，分别等 30 / 60 / 120 秒重试最多 3 次；成功一次或你发一条新消息就清零。`/xh-resume [on | off | cancel | status]` 控制，`cancel` 只取消正在等的那一次。
  - 正在等待的续跑在重载或重启后保留；过期超过 10 分钟就不再自动发送，改为告警，请点“继续”。
  - 次数用完会记一条告警，会话不算完成。
- 后台任务卡住告警：普通 `bg_run` 任务长时间没有输出时（默认 10 分钟，`XH_BG_STALL_MINUTES`）提醒一次；输出恢复后重新计时。模型可以用 `xh_bg_expect_quiet` 声明某个任务预计会安静多久。
- 合并唤醒：同一时间窗里结束的多个后台任务只唤醒模型一次（`XH_BG_COALESCE=off` 关闭，`XH_BG_COALESCE_MS` 调窗口，上限 15 秒）。
- 模型正在回复时到期的提醒先暂存，等它停下再核对，过期的不再报。

## 安装

```bash
pi install git:github.com/XRH66/pi-xh-resilience
```

更新：`pi update git:github.com/XRH66/pi-xh-resilience`。改动见 [CHANGELOG.md](CHANGELOG.md)。

需要 Pi（`@earendil-works/pi-coding-agent`）1.10 或更高版本。在 Windows 11 x64 上开发与测试。
卡住告警与合并唤醒依赖 `pi-background-tasks`（`bg_run`）。

## 配置

设置写在 `~/.pi/agent/xh-config/xh-resilience.json`，下一轮对话生效，没写的用默认值：

```json
{ "values": { "coalesceSeconds": 5 } }
```

| 键 | 默认 | 取值 | 环境变量 | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| `coalesceSeconds` | `5` | 1–15 | `XH_BG_COALESCE_MS` | 后台完成通知合并（秒）。后台任务陆续结束时，先攒这么久再合并唤醒一次。环境变量 XH_BG_COALESCE_MS 按毫秒生效，XH_BG_COALESCE=off 可关闭合并。 |
| `stallBaseMinutes` | `10` | 0–1440 | `XH_BG_STALL_MINUTES` | 默认静默阈值（分钟）。没有声明、也学不到任务节奏时，连续这么久没有新输出才算疑似卡住。0 表示关闭卡住检测。 |
| `stallGapFactor` | `3` | 1–10 | `XH_BG_STALL_GAP_FACTOR` | 按任务节奏放宽的倍数。没声明静默时长的任务，阈值取“默认阈值”和“该任务目前最长的输出间隔 × 这个倍数”中较大的一个，最多 24 小时。 |
| `stallProcessCheck` | `true` | `true` / `false` | `XH_BG_STALL_PROCESS_CHECK` | 进程仍在干活就不算卡住。静默达到阈值、准备提醒前，隔 30 秒两次检查任务进程树的 CPU 时间和读写字节；还在增长就重新计时，不上报。 |
| `stallEscalate` | `true` | `true` / `false` | `XH_BG_STALL_ESCALATE` | 同一任务第二次静默只提醒、不唤醒。同一任务连续第二段静默不再叫醒模型，改为给你一条“任务疑似卡住，建议停止”的通知；关闭后每段静默照旧唤醒模型。 |
| `maxAutoTurns` | `6` | 1–50 | `XH_MAX_AUTO_TURNS` | 连续自动唤醒上限（轮）。中间没有用户消息时，连续自动开启的轮次（后台任务唤醒、卡住检测、断线续跑）达到这个数就暂停自动唤醒并提醒你；你发任意消息后清零。 |
| `resumeAttempts` | `3` | 0–10 | `XH_RESUME_ATTEMPTS` | 断网续跑次数。网络类模型错误停下后最多自动续跑几次，依次等待 30、60、120 秒（更多次数仍按 120 秒）。0 表示不续跑。 |

设置文件里写了的优先于环境变量。本扩展把有效值与来源写到同目录的 `xh-resilience.schema.json`。

## 代码结构

| 文件 | 内容 |
| :--- | :--- |
| `index.ts` | 接 Pi 的事件，注册命令 |
| `autoResume.ts`、`resumeRules.ts` | 断线续跑与判断规则 |
| `backgroundTasks.ts`、`bgTaskInfo.ts` | 跟踪后台任务，接管完成唤醒 |
| `watchdog.ts`、`processTree.ts` | 卡住检测与进程检查 |
| `wakeQueue.ts` | 什么时候把排队的事件发给模型 |
| `arbiter.ts`、`arbiterEvents.ts`、`arbiterStateFile.ts` | 自动消息的统一队列、上限、告警与状态文件 |
| `branchScan.ts` | 启动或重载后读会话历史 |

## 开发与测试

用 Node.js 24 自带的测试运行器（直接运行 TypeScript，无需安装依赖）：

```bash
npm test
```

## 许可证

[MIT](LICENSE) © 2026 XRH66
