# ADR 0052：告警轮次编排下沉为纯 Coordinator（AlertRoundCoordinator）

- 状态：已接受
- 日期：2026-12-23

## 上下文

`AlertEngineService` 虽已将条件比较下沉到 `AlertEvaluator`（ADR 0017），但仍在一个
400 行类中混杂轮次循环、内存 `breachStart` 变更、新建/更新事件字段组装、恢复循环、
`channelIds` 逗号串解析与渠道过滤、抑制集群计算，以及仓储/通知 IO。轮次编排无法脱离
Spring / DB / 真实通知做纯单测，且 `channelIds` 在每次派发时重复解码并重复查询启用渠道。

## 决定

1. 新增纯 Java `service/alert/AlertRoundCoordinator`（无 Spring / DB 调用，
   时间由调用方传入 `now` 与 `Clock`；唯一类型依赖为内存实体 POJO `AlertEvent` /
   `AlertNotificationConfig` 与 typed `DeclineHit`）：
   - typed 前态：`RuleSpec`（含 `ChannelPlan`）、`Target`、`firingByAgg`、`breachStart`、
     `suppressedClusters`、`enabledChannels`；
   - `ChannelPlan.decode` 每轮解码一次 `channelIds` 逗号串，`selectChannels` 按计划过滤启用渠道；
   - `indexFiringByAgg` / `resolveSuppressedClusters` 收口 FIRING 索引与抑制集群解析；
   - `planRound` 内部复用 `AlertEvaluator`（ADR 0017 契约不变）与 `AlertEventLifecycle`（ADR 0045），
     产出 `RoundOutcome(breachStartPut, breachStartRemove, changes)`，每个 `EventChange`
     携带已组装的事件与 `dispatch` / `channels` 决策。
2. `AlertEngineService` 退为仓储/通知 IO shell：每轮取启用规则、解码渠道计划、查一次启用渠道、
   抑制集群判定、按规则×集群读 FIRING 事件，应用 `breachStart` 变更、按 `EventChange` 派发通知
   并落库；`evaluate()` 与 `cleanupResolvedEvents()` 签名不变。
3. 新增纯单测 `AlertRoundCoordinatorTest`：抑制、冷却、恢复循环、渠道过滤、新建/更新事件字段与骤降 HIT 过滤。

## 边界

- **不改** HTTP/DB 契约、Controller 签名、DB schema/entity、抑制/冷却/恢复/渠道过滤语义与
  新建/更新事件字段（仅搬不改）；消息文案与渠道最终集合逐字不变；
- **不改** ADR-0017 的 `AlertEvaluator` 契约、ADR-0031 的键/目录、ADR-0045 的生命周期；
- **不改** GLOSSARY.md、ADR 0001-0046/0048、前八轮 48 个候选、第九轮组 A 改动、
  docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
