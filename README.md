> **本仓库已停止更新，11 个扩展合并到了 [oxherd-extensions](https://github.com/XRH66/oxherd-extensions)。** 换过去要先卸掉这个，否则会加载两遍：
>
> ```bash
> pi remove git:github.com/XRH66/pi-xh-resilience
> pi install git:github.com/XRH66/oxherd-extensions
> ```
>
> 只想用其中几个，见[新仓库的说明](https://github.com/XRH66/oxherd-extensions#只用其中几个)。
>
> This repository is archived. Development continues in [oxherd-extensions](https://github.com/XRH66/oxherd-extensions).

# pi-xh-resilience

> 模型出错后自动续跑、额度用完换备用模型、后台任务卡住告警、多个后台任务结束时合并唤醒。
>
> Auto-resume after passing model errors, a backup model when the quota runs out, background-task stall watchdog and coalesced task wake-ups for Pi.

本扩展来自 Oxherd 桌面应用（基于 Pi 的 Windows 桌面端）。下面列的功能单独安装也能用；Oxherd 会额外读取它写的状态文件，在界面上显示。

## 功能

- 自动续跑：模型调用因断网、限流或模型服务繁忙中断、Pi 完全停下后，分别等 30 / 60 / 120 秒重试最多 3 次，对方说了要等多久就按对方说的等（超过 10 分钟不自己等）；成功一次或你发一条新消息就清零。`/xh-resume [on | off | cancel | status]` 控制，`cancel` 只取消正在等的那一次。
  - 正在等待的续跑在重载或重启后保留；过期超过 10 分钟就不再自动发送，改为告警，请点“继续”。
  - 额度用完或次数用完时，可以换用你指定的备用模型继续，不会自动换回；没指定就停下。
  - 次数用完会记一条告警，会话不算完成。
- 自动唤醒有上限：连续几轮没有进展就暂停并提醒你。后台任务跑成了、改成了文件、任务清单里又做完一项，都算有进展。
- 后台任务卡住告警：普通 `bg_run` 任务长时间没有输出时（默认 10 分钟，`XH_BG_STALL_MINUTES`）提醒一次；输出恢复后重新计时。模型可以用 `xh_bg_expect_quiet` 声明某个任务预计会安静多久。
- 合并唤醒：同一时间窗里结束的多个后台任务只唤醒模型一次（`XH_BG_COALESCE=off` 关闭，`XH_BG_COALESCE_MS` 调窗口，上限 15 秒）。
- 模型正在回复时到期的提醒先暂存，等它停下再核对，过期的不再报。

## 在 Oxherd 里

必带。不带它时，模型因断网、限流或服务繁忙出错停下后不会自动续跑；额度用完或续跑次数用尽时，也不会换用备用模型。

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
| `coalesceSeconds` | `5` | 1–15 | `XH_BG_COALESCE_MS` | 后台完成通知合并（秒）。后台任务陆续结束时，等待该时长后合并唤醒一次。环境变量 XH_BG_COALESCE_MS 以毫秒为单位，XH_BG_COALESCE=off 可关闭合并。 |
| `stallBaseMinutes` | `10` | 0–1440 | `XH_BG_STALL_MINUTES` | 默认静默阈值（分钟）。未声明静默时长且无法判断任务节奏时，连续无新输出达到该时长即视为疑似卡住。0 表示关闭卡住检测。 |
| `stallGapFactor` | `3` | 1–10 | `XH_BG_STALL_GAP_FACTOR` | 按任务节奏放宽的倍数。未声明静默时长的任务，阈值取“默认阈值”和“该任务当前最长输出间隔 × 该倍数”中的较大值，最多 24 小时。 |
| `stallProcessCheck` | `true` | `true` / `false` | `XH_BG_STALL_PROCESS_CHECK` | 进程仍活动时不视为卡住。静默达到阈值后，间隔 30 秒两次检查任务进程树的 CPU 时间和读写字节，仍在增长则重新计时，不提醒。 |
| `stallEscalate` | `true` | `true` / `false` | `XH_BG_STALL_ESCALATE` | 同一任务第二次静默时仅提醒，不唤醒。同一任务连续第二次静默时不再唤醒模型，改为通知“任务疑似卡住，建议停止”。关闭后每次静默均唤醒模型。 |
| `maxAutoTurns` | `6` | 1–50 | `XH_MAX_AUTO_TURNS` | 自动唤醒上限（轮）。没有用户消息时，自动开启的轮次连续达到该值仍无进展则暂停并提醒。有进展时重新计数，累计最多为该值的 10 倍，发送任意消息后清零。 |
| `resumeAttempts` | `3` | 0–10 | `XH_RESUME_ATTEMPTS` | 出错续跑次数。因网络中断、限流或模型服务繁忙停止后，自动续跑的最多次数。依次等待 30、60、120 秒，服务要求更长时间时以服务为准。0 表示不续跑。 |
| `backupModel` | 空 | `provider/model` | `XH_BACKUP_MODEL` | 额度用完后的备用模型。额度用完或续跑次数用尽时，当前会话切换到该模型继续。 |

设置文件里写了的优先于环境变量。本扩展把有效值与来源写到同目录的 `xh-resilience.schema.json`。

## 代码结构

| 文件 | 内容 |
| :--- | :--- |
| `index.ts` | 接 Pi 的事件，注册命令 |
| `autoResume.ts`、`resumeRules.ts` | 出错续跑 |
| `modelErrors.ts` | 是哪一类错误、该等多久 |
| `modelSwitch.ts` | 换用备用模型 |
| `backgroundTasks.ts`、`bgTaskInfo.ts` | 跟踪后台任务，接管完成唤醒 |
| `watchdog.ts`、`processTree.ts` | 卡住检测与进程检查 |
| `wakeQueue.ts` | 什么时候把排队的事件发给模型 |
| `arbiter.ts`、`arbiterEvents.ts`、`arbiterStateFile.ts` | 自动消息的统一队列、上限、告警与状态文件 |
| `progress.ts` | 自动开启的一轮有没有进展 |
| `branchScan.ts` | 启动或重载后读会话历史 |
| `sessionHold.ts` | 是否在等用户回答，或收尾检查没过 |
| `hostRuntime.ts` | 各部分共用的时钟、定时器、文件与进程查询、当前设置 |
| `xhConfig.ts`、`extensionSettings.ts` | 设置项定义、读取与校验 |
| `testKit.ts` | 测试共用的搭场景代码 |

## 开发与测试

用 Node.js 24 自带的测试运行器（直接运行 TypeScript，无需安装依赖）：

```bash
npm test
```

## 许可证

[MIT](LICENSE) © 2026 XRH66
