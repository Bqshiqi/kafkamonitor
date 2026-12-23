# ADR 0028：巡检 cron 边界纯状态机（CronTriggerGate）

- 状态：已接受
- 日期：2026-12-23

## 上下文

`InspectionScheduleService.tick()` 每 30 秒轮询一次数据库开关与 cron，并在同一方法里内联维护
`lastTrigger` / `lastCron` 两个可变字段、计算 cron 下次触发点、推进游标、执行单飞与巡检。
时间与状态判定耦合在 `@Scheduled` 服务中，无法脱离 Spring 容器与真实时钟做边界单测。

## 决定

1. 新建纯 Java record `service/inspection/CronState(LocalDateTime lastTrigger, String lastCron)`，
   提供 `empty()`；状态不可变，由决策结果整体替换。
2. 新建纯类 `service/inspection/CronTriggerGate`：`decide(state, cron, now, pollSeconds)`
   返回内部 record `Decision(CronState nextState, boolean shouldTrigger)`。逐行沿用原语义：
   首次启用 / cron 变更 / 游标为空 → 基线 `now - pollSeconds` 且不触发；
   `CronExpression.parse(cron).next(lastTrigger)` 已到达（含等于 now）→ 游标推进到 `now`（丢弃错过窗口）并触发；
   否则保留 `lastTrigger` 不触发。
3. `InspectionScheduleService` 注入 `Clock`（默认 `Clock.systemDefaultZone()`，另留测试构造器），
   `tick()` 以 `LocalDateTime.now(clock).withSecond(0).withNano(0)` 生成 `now` 并调用 gate；
   仅保留开关读取、关闭清状态、非法 cron 预校验、单飞 CAS 与巡检执行副作用。

## 为什么

- `gate` 接收显式 `now` 而不自行读时钟，保持纯函数式；`Clock` 注入落在 Service，与
  `InspectionService` 的测试时钟口径一致，也便于在 `CronTriggerGateTest` 中直接验证时间边界。
- 非法 cron 的 `IllegalArgumentException` 由 Service 的 `isValidCron` 预校验并 warn 返回，
  gate 不吞异常；Service 顶层 catch 继续兜底所有异常，失败语义与原来一致。
- `running` 单飞 CAS、开关关闭清状态、异常吞掉 warn 全部留在 Service，抽取只搬不改。

## 边界

- 不改 `runScheduledInspection()`、`cleanupExpiredReports()`、配置读取（`InspectionConfigService`）
  与数据库结构；`CronTriggerGate` 无 Spring bean 依赖（仅借用 `CronExpression` 工具类）。
- 不改 GLOSSARY.md、ADR 0001-0027、第六轮 #1/#2/#3 未提交改动、docs/agents、CLAUDE.md 与两份 docx；
  不写真实凭据。
