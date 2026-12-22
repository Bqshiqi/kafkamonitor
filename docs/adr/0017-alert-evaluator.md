# ADR 0017：告警评估纯状态机与 typed 骤降契约

- 状态：已接受
- 日期：2026-12-22

## 上下文

`AlertEngineService` 把阈值比较、持续时长（`breachStart` 内存 Map）、静默、冷却、抑制、
事件落库与通知派发混在 400 余行中，并直接依赖 `NotificationService` 具体实现与
`ConsumptionStatService.declineReport` 的裸 Map `items`。其中骤降分支只拆 `dropPercent` /
`topicName` / `groupId`，忽略 `status`；而 `ConsumptionStatPlanner` 的 INSUFFICIENT 项
同样可能带有达标的降幅，导致基线不足的项被误判为告警。规则评估依赖 `LocalDateTime.now()`，
无法用固定时钟单测，也缺少「dispatch 不发真实通知」的断言手段。ADR-0016 已产出 typed
`DeclineHit` / `ConsumptionStatSource`，但告警侧尚未接入。

## 决定

1. 新建 `service/alert` 纯状态机：`AlertEvaluator`（无状态、无 Spring 依赖）、typed DTO
   `RuleSnapshot` / `AlertState` / `Decision`、窄端口 `NotificationPort`。
   - `evaluateCondition(value, threshold, conditionOp)` 公开为纯工具：GT / GTE / LT / LTE / EQ
     （EQ 用 1e-6 容差），保持历史 `compare` 语义。
   - `evaluateRule(RuleSnapshot, double|DeclineHit, AlertState, Clock) → Decision`：静默不动作、
     条件不满足 `resolve`、首次命中 `startBreach`、未达 `forMinutes` 保持、达到则 `firing`，
     且 `dispatch` 受 suppress 与冷却（`lastFiredAt + 30min`）约束。
   - `Decision` 以 `resolve / startBreach / firing / dispatch / reason` 表达全部结果，
     Engine 据此更新内存状态、落库与派发。
2. `AlertEngineService` 退为编排：取数、落库（`handleFiring` / `resolveEvent`）、渠道解析、
   通知派发与状态持久化（内存 Map + DB）留在本类；注入 `Clock`（替换 `now()`）、
   `NotificationPort`（替换具体 `NotificationService`）与 `ConsumptionStatSource`。
   `cleanupResolvedEvents` / `evaluate` 的 public 签名不变。
3. `NotificationService implements NotificationPort`；渠道选择与异常吞掉等行为不变。
4. `ConsumptionStatSource` 增加 `declineHits(...)` typed 出口，`DefaultConsumptionStatSource`
   复用 `ConsumptionStatPlanner.analyzeDecline` 产出 `List<DeclineHit>`（不再 Map 拆包）；
   `ConsumptionStatService.declineReport` 的 Map 方法原样保留给 Controller。
5. `AlertEvaluatorTest`：固定 Clock + 构造 typed 前态，覆盖比较运算符、持续时长、静默、
   冷却、suppress、dispatch 与 drop 状态过滤；不连 DB / Kafka / 通知，不启动 Spring Context。

## 为什么

- 纯状态机把「判定」与「IO」彻底分离：比较、时长、冷却、抑制可脱离 Spring / DB / 时钟断言。
- 前态由 Engine 组装后以 typed 传入，Evaluator 不持有 Map / DB / 真实时钟，决策可重放。
- `NotificationPort` 让单测能断言「firing 但 dispatch=false 时不发真实通知」。

## 与 ADR-0016 的串联与误报修复

- ADR-0016 产出的 `DeclineHit` / `ConsumptionStatPlanner.analyzeDecline` 是本 ADR 的输入契约：
  Source 的 `declineHits` 直接返回 planner 的 `report.items()`（已是 HIT-only），
  Engine 的 `resolveDropTargets` 再经 `AlertEvaluator.isHit` 显式过滤，双层防御。
- **修复误报**：非 `status==HIT` 的 DeclineHit（INSUFFICIENT / NORMAL）一律视为未命中，
  不再因降幅达标但基线不足而触发告警。

## 边界

- **不改 Controller / 前端 Map 契约**：`declineReport` 外层字段与 item 字段逐项保留，
  告警引擎只新增 typed 出口，前端零改动。
- **不依赖 KCM**：Source 仅注入读 module 与统计仓储，port → facade 反向依赖不引入。
- **不改变事件语义**：聚合键、occurrenceCount、静默清状态、抑制计数、冷却合并外发均保持。
- **冷却常量来源**：Engine 组装 `AlertState` 时显式注入 30 分钟，Evaluator 不自带默认值以外的策略。
- **GLOSSARY.md 不在本次范围**，不改动。
