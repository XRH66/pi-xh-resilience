# pi-xh-resilience

> 网络出错后自动续跑、后台任务卡住告警、多个后台任务结束时合并唤醒。
>
> Auto-resume after network errors, background-task stall watchdog and coalesced task wake-ups for Pi.

本扩展来自 X Harness 桌面应用（基于 Pi 的 Windows 桌面端）。下面列的功能单独安装也能用；X Harness 会额外读取它写的状态文件，在界面上显示。

## 功能

- 自动续跑：模型调用因网络类错误中断、Pi 完全停下后，分别等 30 / 60 / 120 秒重试最多 3 次；成功一次就清零。`/xh-resume [on | off | cancel | status]` 控制，`cancel` 只取消正在等的那一次。
- 后台任务卡住告警：普通 `bg_run` 任务长时间没有输出时（默认 10 分钟，`XH_BG_STALL_MINUTES`）提醒一次；输出恢复后重新计时。模型可以用 `xh_bg_expect_quiet` 声明某个任务预计会安静多久。
- 合并唤醒：同一时间窗里结束的多个后台任务只唤醒模型一次（`XH_BG_COALESCE=off` 关闭，`XH_BG_COALESCE_MS` 调窗口，上限 15 秒）。
- 模型正在回复时到期的提醒先暂存，等它停下再核对，过期的不再报。

## 安装

```bash
pi install git:github.com/XRH66/pi-xh-resilience
```

需要 Pi（`@earendil-works/pi-coding-agent`）1.10 或更高版本。在 Windows 11 x64 上开发与测试。
卡住告警与合并唤醒依赖 `pi-background-tasks`（`bg_run`）。

## 配置

可选配置文件 `~/.pi/agent/xh-config/xh-resilience.json`；有效值与来源写到同目录的 `xh-resilience.schema.json`。

## 开发与测试

用 Node.js 24 自带的测试运行器（直接运行 TypeScript，无需安装依赖）：

```bash
npm test
```

## 许可证

[MIT](LICENSE) © 2026 XRH66
